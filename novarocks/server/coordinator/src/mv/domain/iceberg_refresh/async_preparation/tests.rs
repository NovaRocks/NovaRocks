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
    DefinitionAnalysisFailure, RefreshError, definition_analysis_failure, stale_definition_error,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_sql::{
    analyze_error::{AnalyzeError, AnalyzeErrorKind},
    compiler::{
        CheckSubject, SqlCompileControl, SqlCompileError, SqlMvRefreshAnalysisContext,
        SqlPlannerTableSnapshot, analyze_mv_refresh_input,
    },
    planning::catalog::PlannerMemoryCatalog,
};

#[test]
fn definition_analysis_failure_keeps_only_confirmed_effect_rejections() {
    let query = novarocks_sql_parser::parser::parse_query("SELECT IF(false, random(), 0e0) AS id")
        .expect("parse definition");
    let catalog = PlannerMemoryCatalog::default();
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    use crate::fixtures::functions::{Numeric, Value, installed};
    let sealed = installed(&[&Numeric, &Value]);
    let functions = sealed.metadata();
    let effect = analyze_mv_refresh_input(SqlMvRefreshAnalysisContext {
        query: Box::new(query.clone()),
        current_database: "db".to_owned(),
        catalog: &catalog,
        functions,
        sealed_functions: sealed.clone(),
        constant_policy: crate::application::test_constant_policy(),
        control: SqlCompileControl::unbounded(),
        subject: CheckSubject::Statement,
    })
    .expect_err("reject the effect in the original definition");
    let SqlCompileError::Analyze(effect) = effect else {
        panic!("expected a typed analysis rejection");
    };
    assert_eq!(effect.kind(), AnalyzeErrorKind::MvDefinitionEffect);
    let unsupported = AnalyzeError::unsupported_expression(effect.message(), query.span);

    let rejected = RefreshError::from(SqlCompileError::Analyze(effect.clone()));
    let DefinitionAnalysisFailure::Deterministic(rejected) = definition_analysis_failure(&rejected)
    else {
        panic!("a confirmed effect rejection invalidates the definition");
    };
    assert_eq!(rejected.0.analyze_error(), Some(&effect));

    let generic = RefreshError::from(SqlCompileError::Analyze(unsupported.clone()));
    let DefinitionAnalysisFailure::Transient(generic) = definition_analysis_failure(&generic)
    else {
        panic!("a generic unsupported expression must preserve its original disposition");
    };
    assert_eq!(generic.0.analyze_error(), Some(&unsupported));

    let cancelled = RefreshError::from(SqlCompileError::Cancelled);
    let DefinitionAnalysisFailure::Transient(cancelled) = definition_analysis_failure(&cancelled)
    else {
        panic!("cancellation must preserve its original disposition");
    };
    assert_eq!(
        cancelled.0.compile_control_error(),
        Some(novarocks_scalar_types::CompileControlError::Cancelled)
    );

    let source = RefreshError::from(ConnectorError::new(
        ConnectorErrorKind::Unavailable,
        "refresh source unavailable",
    ));
    let DefinitionAnalysisFailure::Transient(source) = definition_analysis_failure(&source) else {
        panic!("source access failures must preserve their original disposition");
    };
    let connector_error = source
        .0
        .original_failure()
        .and_then(|cause| cause.downcast_ref::<ConnectorError>())
        .expect("original connector error");
    assert_eq!(connector_error.kind(), ConnectorErrorKind::Unavailable);
    assert_eq!(connector_error.message(), "refresh source unavailable");
}

#[test]
fn missing_stored_definition_column_keeps_stale_view_error_identity() {
    let query = novarocks_sql_parser::parser::parse_query("SELECT region FROM orders").unwrap();
    let error = AnalyzeError::unknown_column("Column 'region' cannot be resolved.", query.span);
    let failure = RefreshError::from(SqlCompileError::Analyze(error));
    let DefinitionAnalysisFailure::Deterministic(original) = definition_analysis_failure(&failure)
    else {
        panic!("a missing stored column invalidates the original definition");
    };
    let stale = stale_definition_error(failure.0.to_string(), Some(original));
    let stale = stale.0.analyze_error().unwrap();
    assert_eq!(stale.kind(), AnalyzeErrorKind::ViewIsStale);
    assert!(
        stale
            .message()
            .contains("Column 'region' cannot be resolved.")
    );
}

#[test]
fn current_binding_retains_public_definition_and_inner_position() {
    use novarocks_connector_types::{CatalogHandle, CatalogName, CatalogVersion};
    use novarocks_mv::persistence::test_support::{KeyedProjectionFixture, observed_current_keyed};
    use novarocks_sql::compiler::SqlCapturedCatalogPreparation;

    let mut fixture = KeyedProjectionFixture::new(
        novarocks_mv::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
        Some(11),
    );
    let sql = "SELECT mystery '1' AS v FROM ice.sales.orders";
    fixture.definition.query.effective_sql = sql.into();
    let projection = fixture.build().unwrap();
    let current = observed_current_keyed(
        &projection,
        CatalogHandle::new(
            CatalogName::parse("ice").unwrap(),
            CatalogVersion::from_bytes([1; 32]),
        ),
    );
    let view = super::stored_mv_identity(&projection);
    let query = super::read_stored_mv_query(sql, &view).unwrap();
    let error = SqlCapturedCatalogPreparation::try_new(
        query,
        Some("ice"),
        "sales",
        SqlCompileControl::unbounded(),
    )
    .err()
    .expect("unknown typed literal during catalog discovery");
    let failure = super::stored_analysis_failure(error.into(), &view, sql);
    let stale = super::current_binding(&current, &Err(failure)).unwrap_err();
    let error = stale.0.analyze_error().unwrap();
    assert_eq!(error.kind(), AnalyzeErrorKind::ViewIsStale);
    assert_eq!(error.stored_definition().unwrap().name(), "ice.sales.v_mv");
    assert_eq!(error.stored_view_definition_source(), Some(sql));
    assert!(error.to_user_error(None).location().is_none());
    let cause = std::error::Error::source(error)
        .unwrap()
        .downcast_ref::<AnalyzeError>()
        .unwrap();
    let original = cause.to_user_error(Some(sql));
    let location = original.location().unwrap();
    assert_eq!((location.line(), location.column()), (1, 8));
    assert!(stale.to_string().contains(original.message()));
}

#[tokio::test]
async fn prior_policy_volatility_and_unversioned_reads_prevent_a_fresh_skip() {
    use crate::mv::domain::freshness::policy_sources_current;
    use novarocks_mv::persistence::{
        codec::keyed::PolicyFreshness, test_support::KeyedProjectionFixture,
    };
    let mut fixture = KeyedProjectionFixture::new(
        novarocks_mv::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
        Some(11),
    );
    let controls = novarocks_catalog::ConnectorControlHost::new();
    let stop = novarocks_resource_api::stop::StopSource::new();
    let context = novarocks_connector_api::connector::ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(5),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let prior = fixture.publication.as_mut().unwrap();
    for (freshness, current) in [
        (PolicyFreshness::Comparable, true),
        (PolicyFreshness::Unversioned, false),
        (PolicyFreshness::NonDeterministic, false),
    ] {
        prior.policy_freshness = freshness;
        assert_eq!(
            policy_sources_current(Some(prior), &controls, &context, None)
                .await
                .unwrap(),
            current
        );
    }
}
