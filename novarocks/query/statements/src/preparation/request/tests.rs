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

use crate::admitted_query_context::{RequestAdmission, RequestContext};
use crate::cancellation::{QueryCancellationReason, QueryCancellationSource};
use crate::preparation::request::connector_request_context_for_execution;
use novarocks_cluster_types::ClusterRole;
use novarocks_sql::compiler::SessionOptimizerSettings;

#[tokio::test]
async fn registered_publication_and_credentials_follow_the_original_decision_across_stop_replacement()
 {
    use crate::cancellation::deadlines::StatementService;
    use crate::{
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
            crate::identity::StatementIdentity::declared("root").unwrap(),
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
    use novarocks_connector_types::{
        CATALOG_VERSION_BYTES, CatalogHandle, CatalogName, CatalogVersion, ConnectorIdentity,
        CredentialNames, ExtraCredentials,
    };
    let catalog = CatalogHandle::new(
        CatalogName::try_from_canonical("shop").unwrap(),
        CatalogVersion::from_bytes([9; CATALOG_VERSION_BYTES]),
    );
    // The administrator may map the same key to a named login. Selecting
    // one consumer must not remove the input from the other.
    let mut extra = ExtraCredentials::default();
    extra.insert("token".into(), "shop_reader".into());
    let login = CredentialNames {
        user: Some("token".into()),
        password: None,
    };
    let credentials =
        crate::session::StatementCredentials::select(extra, &[(catalog.clone(), login)].into());
    let state = credentials
        .catalog
        .as_ref()
        .unwrap()
        .get_or_insert_with(|| 7u8);
    let weak = Arc::downgrade(&state);
    drop(state);
    owner.decision().bind_query_credentials(credentials);
    let context = super::connector_request_context_for_query(owner.query_cancellation()).unwrap();
    assert_eq!(
        context.catalog_credentials().unwrap().get("token"),
        Some("shop_reader")
    );
    let view = context
        .clone()
        .with_definer(ConnectorIdentity::new("view_owner", vec![]).unwrap());
    assert!(view.is_definer());
    assert!(view.catalog_credentials().is_none());
    assert!(view.login_override(&catalog).unwrap().user.as_deref() == Some("shop_reader"));
    drop(view);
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
    assert!(owner.decision().query_credentials().is_err());
    assert!(super::connector_request_context_for_query(owner.query_cancellation()).is_err());
    assert!(projected.login_override(&catalog).unwrap().user.as_deref() == Some("shop_reader"));
    assert_eq!(
        projected.catalog_credentials().unwrap().get("token"),
        Some("shop_reader")
    );
    drop(projected);
    assert!(weak.upgrade().is_some());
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
    drop(context);
    assert!(weak.upgrade().is_none());
    let _ = owner.protocol_fail();
}

#[test]
fn connector_origins_follow_each_reference_without_changing_the_statement() {
    use crate::sql::session::registry::SessionPropertyInputs;
    use novarocks_connector_api::connector::read_stack::ConnectorSession;
    use novarocks_connector_types::ConnectorIdentity;

    for source in [None, Some("client")] {
        let mut origin = ConnectorSession::try_new(
            "client_query_42",
            "alice",
            "UTC",
            "en_US",
            std::time::SystemTime::now(),
        )
        .unwrap()
        .with_node_version("published-release".into());
        if let Some(name) = source {
            origin = origin.with_source(name);
        }
        let mut inputs = SessionPropertyInputs::default();
        inputs.origin = Some(origin.into());
        let cancellation = QueryCancellationSource::new();
        let request = RequestContext::admit(
            RequestAdmission::new(
                None,
                "db".to_owned(),
                ClusterRole::Coordinator,
                crate::statement_workers::testkit::statement_workers(0),
                None,
                cancellation.view(),
                SessionOptimizerSettings::default(),
                super::test_statement_settings(),
                None,
            )
            .with_session_property_inputs(inputs),
        );
        let mut extra = novarocks_connector_types::ExtraCredentials::default();
        extra.insert("token".into(), "private".into());
        let original = connector_request_context_for_execution(None, request.execution())
            .unwrap()
            .with_catalog_credentials(extra.catalog_credentials());
        let alice = request.connector_identity().unwrap().clone();
        assert!(!original.is_definer());
        assert_eq!(original.access_identity(), Some(&alice));
        for owner in [
            alice.clone(),
            ConnectorIdentity::new("alice", vec!["owners".into()]).unwrap(),
            ConnectorIdentity::new("bob", vec!["analytics".into()]).unwrap(),
        ] {
            let derived = original.clone().with_definer(owner.clone());
            let child = original.clone().with_publication_from(&derived).unwrap();
            assert_eq!(child.deadline(), original.deadline());
            assert_eq!(child.identity(), original.identity());
            assert!(child.is_definer());
            assert!(child.catalog_credentials().is_none());
            assert!(
                child
                    .clone()
                    .with_definer(alice.clone())
                    .catalog_credentials()
                    .is_none()
            );
            assert_eq!(child.access_identity(), Some(&owner));
            assert_eq!(child.node_version(), Some("published-release"));
            let session = super::connector_session(&child).unwrap();
            assert_eq!(session.query_id(), "client_query_42");
            assert_eq!(session.source(), source);
            assert_eq!(session.user(), owner.user().as_ref());
            let restored = crate::preparation::bindings::for_subject(
                &child,
                &novarocks_sql::compiler::CheckSubject::Statement,
            );
            assert!(!restored.is_definer());
            assert_eq!(
                restored.catalog_credentials().unwrap().get("token"),
                Some("private")
            );
            assert_eq!(restored.access_identity(), Some(&alice));
            assert_eq!(super::connector_session(&restored).unwrap().user(), "alice");
            assert_eq!(restored.identity(), original.identity());
            assert_eq!(child.access_identity(), Some(&owner));
        }
        assert_eq!(original.statement_session().unwrap().user(), "alice");
        assert_eq!(original.access_identity(), Some(&alice));
    }
}

#[tokio::test]
async fn connector_context_preserves_admitted_deadline_and_cancellation() {
    let cancellation = QueryCancellationSource::new();
    let deadline = Instant::now() + Duration::from_secs(17);
    let request = RequestContext::admit(RequestAdmission::new(
        None,
        "db".to_string(),
        ClusterRole::Coordinator,
        crate::statement_workers::testkit::statement_workers(0),
        Some(deadline),
        cancellation.view(),
        SessionOptimizerSettings::default(),
        super::test_statement_settings(),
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

    let configured = super::QueryOptions {
        query_max_run_time_ms: Some(50),
        ..Default::default()
    };
    let connector =
        connector_request_context_for_execution(Some(&configured), request.execution()).unwrap();
    assert_eq!(
        connector.identity(),
        &novarocks_connector_types::OperationIdentity::Statement(
            request.connector_identity().unwrap().clone()
        )
    );
    assert_eq!(
        crate::preparation::request::connector_session(&connector)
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
        crate::statement_workers::testkit::statement_workers(0),
        None,
        QueryCancellationSource::new().view(),
        SessionOptimizerSettings::default(),
        super::test_statement_settings(),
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

    let configured = super::QueryOptions {
        query_max_run_time_ms: Some(50),
        ..Default::default()
    };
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
