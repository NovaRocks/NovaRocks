// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_access_control::TableName;
use novarocks_access_control_testkit::{Call, TestPolicy};
use novarocks_query::connector_read_facts::ConnectorReadError;
use novarocks_resource_api::stop::StopSource;
use novarocks_sql::{
    analyze_error::AnalyzeErrorKind,
    compiler::{
        OptimizerWorkerCount, SqlCompileControl, SqlCompileError, SqlDmlCatalogPreparation,
        SqlStatementInput,
    },
    planning::dml::{DmlStatisticsSnapshot, begin_insert_io},
};
use std::time::{Duration, Instant};

fn values() -> IoFacts {
    let control = SqlCompileControl::unbounded();
    let session = SqlSessionContext {
        current_catalog: Some("lake".into()),
        current_database: "src".into(),
        optimizer_settings: Default::default(),
        sql_semantics: Default::default(),
    };
    let source = SqlDmlCatalogPreparation::try_new(
        SqlStatementInput::parsed_query(Box::new(
            novarocks_sql_parser::parser::parse_query("VALUES (1)").unwrap(),
        )),
        session.clone(),
        control.clone(),
        RootDistributionRequirement::Any,
    )
    .unwrap();
    let functions = crate::test_functions::identity_only();
    let plan = source
        .analyze(
            &[],
            functions.metadata(),
            functions.clone(),
            novarocks_query::preparation::testing::test_constant_policy(),
        )
        .unwrap();
    let stats = DmlStatisticsSnapshot::empty();
    let (io, needs) = begin_insert_io(
        SqlOptimizeRequest::new(plan, &stats, OptimizerWorkerCount::UNKNOWN, control.clone()),
        &session.optimizer_settings,
        completed_plan_dop_domain(None).unwrap(),
    )
    .unwrap();
    assert!(needs.is_empty());
    io.finish(Vec::new(), &control)
        .unwrap()
        .with_output("lake", "dst", "orders")
}

#[tokio::test]
async fn even_values_requires_the_callers_visibility_of_the_output() {
    let stop = StopSource::new();
    let connector = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let policy = Arc::new(TestPolicy::default());
    let table = TableName::new("dst", "orders");
    let io = visible_io(&connector, policy.clone(), values())
        .await
        .unwrap();
    let access = caller_access(&connector, policy.clone()).unwrap();
    assert_eq!(
        policy.calls(),
        vec![(
            access.subject,
            Call::Tables("lake".into(), [table.clone()].into_iter().collect()),
        )]
    );
    policy.hide_table("lake", table);
    assert!(matches!(
        visible_io(&connector, policy.clone(), io).await,
        Err(SqlCompileError::Analyze(error)) if error.kind() == AnalyzeErrorKind::PermissionDenied
    ));
    stop.request_stop();
    assert!(matches!(
        visible_io(&connector, policy.clone(), values()).await,
        Err(SqlCompileError::Cancelled)
    ));
    assert_eq!(policy.calls().len(), 2);
}

#[test]
fn connector_refusal_preserves_its_original_cause() {
    let cause = novarocks_failure_types::SharedFailureCause::new(
        novarocks_query::statement_error::StatementError::NotReady,
    );
    assert!(matches!(
        read_error(ConnectorReadError::Original(cause.clone())),
        DmlExecutionError::Compilation(received) if received == cause
    ));
}
