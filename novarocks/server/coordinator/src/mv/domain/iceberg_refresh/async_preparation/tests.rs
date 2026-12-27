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
    BindingRefusal, CurrentBinding, DefinitionAnalysisFailure, RefreshBindingCandidate,
    RefreshBindingObservation, RefreshError, current_binding, definition_analysis_failure,
    refresh_binding_error, stored_analysis_failure,
};
use crate::query_execution::mv_assembly::refresh_explain::explain_binding_refusal;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorError, ConnectorErrorKind,
};
use novarocks_mv::persistence::test_support::{KeyedProjectionFixture, observed_current_keyed};
use novarocks_sql::{
    analyze_error::{AnalyzeError, AnalyzeErrorKind},
    compiler::{
        CheckSubject, SqlCompileControl, SqlCompileError, SqlMvRefreshAnalysisContext,
        SqlPlannerTableSnapshot, analyze_mv_refresh_input,
    },
    planning::catalog::PlannerMemoryCatalog,
};

#[test]
fn definition_rejections_preserve_analysis_control_and_source_categories() {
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
    let DefinitionAnalysisFailure::Deterministic(generic) = definition_analysis_failure(&generic)
    else {
        panic!("an unsupported expression invalidates the stored definition");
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
fn refresh_and_explain_preserve_definition_errors_after_analysis() {
    let view = TableIdentity::new("ice", "sales", "orders_mv");
    let sql = "SELECT region FROM orders";
    let span = novarocks_sql_parser::parser::parse_query(sql).unwrap().span;
    for error in [
        AnalyzeError::unknown_column("Column 'region' cannot be resolved.", span),
        AnalyzeError::mismatched_column_aliases("Alias count changed", span),
        AnalyzeError::duplicate_column_name("Duplicate output column", span),
        AnalyzeError::unsupported_query_shape("Expected a current source", span),
    ] {
        let failure = stored_analysis_failure(
            RefreshError::from(SqlCompileError::Analyze(error.clone())),
            &view,
            sql,
        );
        let DefinitionAnalysisFailure::Deterministic(original) =
            definition_analysis_failure(&failure)
        else {
            panic!("a definition error must reject the saved SQL");
        };
        let refusal = BindingRefusal::Analysis(original);
        let explained = explain_binding_refusal(refusal.clone()).unwrap();
        let failure = refresh_binding_error(refusal);
        let diagnostic = failure.0.analyze_error().unwrap();
        assert_eq!(diagnostic.kind(), error.kind());
        assert_eq!(diagnostic.stored_view_definition_source(), Some(sql));
        assert!(diagnostic.message().contains("ice.sales.orders_mv"));
        assert!(diagnostic.message().contains("at 1:1"));
        assert!(diagnostic.message().contains(error.message()));
        assert_eq!(explained[0], "MV refresh: InvalidDefinition");
        assert_eq!(explained[1], failure.0.message());
    }
}

#[test]
fn ambiguous_stored_reference_preserves_its_analysis_code() {
    use crate::fixtures::functions::{Collection, installed};
    let sql = r#"SELECT s.id FROM (SELECT CAST(ROW(1,2) AS ROW("ID" INTEGER,"id" INTEGER)) s) t"#;
    let catalog = PlannerMemoryCatalog::default();
    let catalog = SqlPlannerTableSnapshot::new(&catalog);
    let sealed = installed(&[&Collection]);
    let error = analyze_mv_refresh_input(SqlMvRefreshAnalysisContext {
        query: Box::new(novarocks_sql_parser::parser::parse_query(sql).unwrap()),
        current_database: "sales".into(),
        catalog: &catalog,
        functions: sealed.metadata(),
        sealed_functions: sealed.clone(),
        constant_policy: crate::application::test_constant_policy(),
        control: SqlCompileControl::unbounded(),
        subject: CheckSubject::Statement,
    })
    .expect_err("ambiguous case-insensitive field reference");
    let view = TableIdentity::new("ice", "sales", "orders_mv");
    let failure = stored_analysis_failure(error.into(), &view, sql);
    let diagnostic = failure.0.analyze_error().unwrap();
    assert_eq!(diagnostic.kind(), AnalyzeErrorKind::AmbiguousName);
    assert_eq!(diagnostic.stored_view_definition_source(), Some(sql));
}

#[test]
fn only_changed_output_becomes_stale_and_access_failure_is_not_an_explain_result() {
    let changed = BindingRefusal::ChangedOutput;
    let explained = explain_binding_refusal(changed.clone()).unwrap();
    let error = refresh_binding_error(changed);
    assert_eq!(
        error.0.analyze_error().unwrap().kind(),
        AnalyzeErrorKind::ViewIsStale
    );
    assert_eq!(explained[0], "MV refresh: InvalidDefinition");
    assert_eq!(explained[1], error.0.message());

    let sql = "SELECT region FROM orders";
    let span = novarocks_sql_parser::parser::parse_query(sql).unwrap().span;
    let denied = AnalyzeError::permission_denied("Owner access denied", span);
    let failure = stored_analysis_failure(
        SqlCompileError::Analyze(denied.clone()).into(),
        &TableIdentity::new("ice", "sales", "orders_mv"),
        sql,
    );
    let DefinitionAnalysisFailure::Transient(original) = definition_analysis_failure(&failure)
    else {
        panic!("access denial must fail REFRESH and EXPLAIN");
    };
    let refusal = BindingRefusal::Transient(original);
    let explained = explain_binding_refusal(refusal.clone()).unwrap_err();
    assert_eq!(explained.0.analyze_error(), Some(&denied));
    assert_eq!(
        refresh_binding_error(refusal).0.analyze_error(),
        Some(&denied)
    );
}

#[test]
fn current_binding_retains_public_definition_and_inner_position() {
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
    let refusal = current_binding(&current, &Err(failure)).unwrap_err();
    let explained = explain_binding_refusal(refusal.clone()).unwrap();
    assert_eq!(explained[0], "MV refresh: InvalidDefinition");
    let failure = refresh_binding_error(refusal);
    let error = failure.0.analyze_error().unwrap();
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
    assert_eq!(error.kind(), cause.kind());
    assert!(failure.to_string().contains(original.message()));
    assert!(explained[1].contains(original.message()));
}

#[test]
fn comparison_proof_controls_refresh_without_changing_the_candidate_mapping() {
    use crate::mv::domain::persistence::source_bindings::MvObservedBinding;
    use novarocks_mv::freshness::MvSourceMappings;
    use novarocks_mv::persistence::keyed_documents::build_view_keyed_versions;

    let mut fixture = KeyedProjectionFixture::new(
        novarocks_mv::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
        Some(11),
    );
    fixture.binding.occurrences[0].complete_name_mapping =
        Some(bytes::Bytes::from_static(b"prior provider mapping"));
    let projection = fixture.build().unwrap();
    let current = observed_current_keyed(
        &projection,
        CatalogHandle::new(
            CatalogName::parse("ice").unwrap(),
            CatalogVersion::from_bytes([1; 32]),
        ),
    );
    let mut document = projection.binding().clone();
    let mapping = bytes::Bytes::from_static(b"new provider mapping");
    document.occurrences[0].complete_name_mapping = Some(mapping.clone());
    assert_eq!(document.digests(), projection.binding().digests());
    let versions = build_view_keyed_versions(
        projection.interpretation(),
        document.clone(),
        projection.mapping().clone(),
        None,
    )
    .unwrap();
    let candidate = RefreshBindingCandidate {
        policy_comparison: Default::default(),
        simple_scan: true,
        shape_supported: true,
        restricted: false,
        previous: Vec::new(),
        query: super::read_stored_mv_query(
            &projection.definition().query.effective_sql,
            &super::stored_mv_identity(&projection),
        )
        .unwrap()
        .into(),
        source_mappings: MvSourceMappings::Unproven,
        mapping_changed: Some(document.occurrences[0].occurrence_id),
        public_view: projection.public_view().clone(),
        refresh_start_ms: 0,
        aggregate_sql_layout: None,
        aggregate_union_branches: vec![],
        aggregate_partition_isolation: None,
        observed: MvObservedBinding {
            relations: vec![],
            document,
            revisions: Default::default(),
            view_sources: vec![],
            direct_output_sources: Default::default(),
            replacement_output_sources: None,
            schemas: Default::default(),
        },
        versions,
        interpretation: projection.interpretation().clone(),
    };
    let mut analyzed = Ok(RefreshBindingObservation::Complete(Box::new(candidate)));
    assert_eq!(
        current_binding(&current, &analyzed).unwrap(),
        CurrentBinding::FullRefresh
    );
    let Ok(RefreshBindingObservation::Complete(candidate)) = &mut analyzed else {
        unreachable!()
    };
    candidate.source_mappings = MvSourceMappings::from_binding(projection.binding());
    candidate.mapping_changed = None;
    assert_eq!(
        current_binding(&current, &analyzed).unwrap(),
        CurrentBinding::Unchanged
    );
    let Ok(RefreshBindingObservation::Complete(candidate)) = analyzed else {
        unreachable!()
    };
    assert_eq!(
        candidate.versions.binding_document.occurrences[0]
            .complete_name_mapping
            .as_ref(),
        Some(&mapping)
    );
}

#[tokio::test]
async fn prior_policy_volatility_and_unversioned_reads_prevent_a_fresh_skip() {
    use crate::mv::domain::policy_sources::policy_sources_current;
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
        (PolicyFreshness::COMPARABLE, true),
        (PolicyFreshness::UNVERSIONED, false),
        (PolicyFreshness::NON_DETERMINISTIC, false),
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
