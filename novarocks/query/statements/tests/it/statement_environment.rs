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
use novarocks_cluster_types::ClusterRole;
use novarocks_query::{
    admitted_query_context::{RequestAdmission, RequestContext, StatementAdmissionContext},
    api::WorkerTopologySnapshot,
    cancellation::{QueryCancellationReason, QueryCancellationSource},
};
use novarocks_scalar_types::{StatementStartUtc, StatementTimeEnvironment, TimeZoneKey};
use novarocks_sql::{
    compiler::SessionOptimizerSettings,
    sql_mode::{SqlSemanticSettings, StatementSessionEnvironment},
};
use std::time::{Duration, Instant};

#[test]
fn statement_environment_survives_initial_admission_and_later_topology_rounds() {
    let environment = StatementTimeEnvironment {
        locale: novarocks_scalar_types::TemporalLocale::Chinese,
        start: StatementStartUtc::try_new(-1, 987_654_321).unwrap(),
        zone: TimeZoneKey::parse("Europe/Warsaw").unwrap(),
    };
    let cancellation = QueryCancellationSource::new();
    let deadline = Some(Instant::now() + Duration::from_secs(30));
    let caller = StatementSessionEnvironment::new(
        novarocks_connector_types::ConnectorIdentity::new(
            "alice",
            vec!["admin".into(), "engineer".into()],
        )
        .unwrap(),
        Some("iceberg".into()),
        None,
    );
    let settings = SqlSemanticSettings::default()
        .with_statement_time(environment)
        .with_statement_session(Some(caller.clone()));
    let initial = RequestContext::admit(RequestAdmission::new(
        None,
        "db".into(),
        ClusterRole::Coordinator,
        WorkerTopologySnapshot::empty(7),
        deadline,
        cancellation.view(),
        SessionOptimizerSettings::default(),
        settings,
        None,
    ));
    let statement = StatementAdmissionContext::new(
        None,
        initial.session().current_database().to_owned(),
        initial.execution().role(),
        initial.execution().deadline(),
        initial.execution().cancellation().clone(),
        initial.execution().optimizer_settings().clone(),
        initial.session().sql_semantics().clone(),
        None,
    );
    let round = statement.for_topology(WorkerTopologySnapshot::empty(8));
    let derived_round = statement
        .clone()
        .for_topology(WorkerTopologySnapshot::empty(9));
    cancellation.request(QueryCancellationReason::ClientDisconnected);
    for (context, revision) in [(initial, 7), (round, 8), (derived_round, 9)] {
        assert_eq!(
            context.connector_identity(),
            Some(caller.connector_identity())
        );
        assert_eq!(
            context.execution().connector_identity(),
            context.connector_identity()
        );
        assert_eq!(context.execution().topology().revision(), revision);
        assert_eq!(context.execution().deadline(), deadline);
        assert!(context.execution().cancellation().is_cancelled());
        assert_eq!(
            context.session().sql_semantics().statement_time(),
            Some(environment)
        );
        assert_eq!(
            context.execution().sql_semantics().statement_time(),
            Some(environment)
        );
        assert_eq!(
            context.session().sql_semantics().statement_session(),
            Some(&caller)
        );
        assert_eq!(
            context.execution().sql_semantics().statement_session(),
            Some(&caller)
        );
    }
}

#[test]
fn operation_identity_keeps_only_effective_user_and_canonical_groups() {
    use novarocks_connector_types::{ConnectorIdentity, OperationIdentity};
    use novarocks_query::identity::{AuthenticationMethod, StatementIdentity};
    let statement = StatementIdentity {
        principal: "alice@example.org".into(),
        mapped_user: "alice".into(),
        original_user: "alice".into(),
        method: AuthenticationMethod::Password,
        secure: true,
        effective: ConnectorIdentity::new("alice", vec!["b".into(), "a".into(), "b".into()])
            .unwrap(),
    };
    assert!(statement.credentials_verified());
    assert_eq!(statement.user().as_ref(), "alice");
    assert_eq!(statement.groups(), ["a", "b"]);
    let empty = ConnectorIdentity::new("alice", vec![]).unwrap();
    assert_ne!(
        OperationIdentity::Statement(empty),
        OperationIdentity::Background
    );
    assert!(ConnectorIdentity::new("", vec![]).is_err());
}
