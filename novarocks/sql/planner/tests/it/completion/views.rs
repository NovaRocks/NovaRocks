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

//! Preserve the public catalog rounds, view identities and error sources across
//! repeated discovery, explicit version selection and definition analysis.

use novarocks_scalar_types::FunctionValueType;
use novarocks_sql::compiler::{
    CatalogRelationFact, CatalogTimeTravelResolution, CompletionLimits, CompletionProtocolError,
    CompletionResource, DEFAULT_COMPLETION_LIMITS, SqlCapturedCatalogPreparation, SqlCompilation,
    SqlCompileControl, SqlCompileError, SqlCompileIntent, SqlCompileProgress,
    SqlCompileProgressError, SqlCompiler, SqlFactBatch, SqlNeedBatch,
};
use novarocks_sql::planning::catalog::SqlViewColumn;
use novarocks_sql::testkit::completion::{
    driver_request, request, selection_reference_facts, view_definition as definition,
};
use std::sync::Arc;

fn start(limits: CompletionLimits) -> SqlCompilation {
    let request = driver_request(
        crate::fixtures::without_builtins(),
        "SELECT x FROM v0",
        SqlCompileIntent::Query,
        false,
        SqlCompileControl::unbounded(),
        limits,
    );
    match SqlCompiler::start(
        request.try_into_completion().unwrap(),
        &SqlCompileControl::unbounded(),
    )
    .unwrap()
    {
        SqlCompileProgress::Incomplete(compilation) => compilation,
        _ => panic!("original relation requires a catalog fact"),
    }
}
fn one_need(compilation: &SqlCompilation) -> novarocks_sql::compiler::CatalogRelationNeed {
    let SqlNeedBatch::CatalogRelations(needs) = compilation.needs() else {
        panic!("catalog round");
    };
    assert_eq!(needs.len(), 1);
    needs[0].clone()
}
fn answer(
    compilation: SqlCompilation,
    sql: &str,
) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    let need = one_need(&compilation);
    let fact = CatalogRelationFact::view(&need, definition(&need, sql)).unwrap();
    SqlCompiler::finish(
        compilation,
        SqlFactBatch::CatalogRelations(vec![fact].into_boxed_slice()),
        &SqlCompileControl::unbounded(),
    )
}

#[test]
fn real_completion_closes_eight_view_rounds_under_the_original_four_phase_limit() {
    let mut compilation = start(DEFAULT_COMPLETION_LIMITS);
    for ordinal in 0..8 {
        let need = one_need(&compilation);
        assert_eq!(need.relation().table, format!("v{ordinal}"));
        assert_eq!(need.allows_local_view_shadow(), ordinal == 0);
        assert_eq!(need.is_definition_context(), ordinal != 0);
        assert!(need.allows_fresh_mv_storage());
        assert_eq!(compilation.usage().rounds, ordinal + 1);
        let sql = if ordinal == 7 {
            "SELECT 1 AS x".into()
        } else {
            format!("SELECT x FROM v{}", ordinal + 1)
        };
        let progress = answer(compilation, &sql).unwrap();
        if ordinal == 7 {
            let completed = progress.into_complete().unwrap();
            assert_eq!(
                completed.plan().result_port().unwrap().fields[0]
                    .alias
                    .as_deref(),
                Some("x")
            );
            return;
        }
        let SqlCompileProgress::Incomplete(next) = progress else {
            panic!("unanswered child cannot complete");
        };
        compilation = next;
    }
    panic!("view closure did not complete");
}

#[test]
fn discovery_credit_never_bypasses_distinct_needs() {
    let compilation = start(CompletionLimits::try_new(1, 2).unwrap());
    let SqlCompileProgress::Incomplete(compilation) =
        answer(compilation, "SELECT x FROM v1").unwrap()
    else {
        panic!("child need");
    };
    assert!(matches!(
        answer(compilation, "SELECT x FROM v2"),
        Err(SqlCompileProgressError::Protocol(
            CompletionProtocolError::BudgetExceeded {
                resource: CompletionResource::DistinctNeeds,
                ..
            }
        ))
    ));
}

#[test]
fn answered_view_need_cannot_be_replayed_to_create_discovery_progress() {
    let compilation = start(DEFAULT_COMPLETION_LIMITS);
    let original = one_need(&compilation);
    let SqlCompileProgress::Incomplete(next) = answer(compilation, "SELECT x FROM v1").unwrap()
    else {
        panic!("child need");
    };
    let replay =
        CatalogRelationFact::view(&original, definition(&original, "SELECT x FROM v1")).unwrap();
    assert!(matches!(
        SqlCompiler::finish(
            next,
            SqlFactBatch::CatalogRelations(vec![replay].into_boxed_slice()),
            &SqlCompileControl::unbounded()
        ),
        Err(SqlCompileProgressError::Protocol(
            CompletionProtocolError::UnexpectedFact(_)
        ))
    ));
}

#[test]
fn immutable_version_cannot_change_body_when_revisited_by_exact_lookup() {
    let compilation = start(DEFAULT_COMPLETION_LIMITS);
    let SqlCompileProgress::Incomplete(next) =
        answer(compilation, "SELECT x FROM iceberg.db.v0").unwrap()
    else {
        panic!("saved exact lookup is distinct");
    };
    let result = answer(next, "SELECT 1 AS x");
    assert!(
        matches!(result, Err(SqlCompileProgressError::Compile(SqlCompileError::Compilation(message))) if message.contains("conflicting definition facts"))
    );
}

#[test]
fn expression_subquery_dependencies_use_saved_context_without_caller_ctes() {
    let request = request(
        crate::fixtures::without_builtins(),
        "WITH leaf AS (SELECT 'caller' AS x) SELECT x FROM v0",
        SqlCompileIntent::Query,
    );
    let SqlCompileProgress::Incomplete(compilation) = SqlCompiler::start(
        request.try_into_completion().unwrap(),
        &SqlCompileControl::unbounded(),
    )
    .unwrap() else {
        panic!("view need");
    };
    let need = one_need(&compilation);
    let mut view = (*definition(&need, "SELECT (SELECT x FROM leaf) AS x")).clone();
    view.default_database = "saved".into();
    view.columns = vec![SqlViewColumn {
        name: "x".into(),
        value_type: FunctionValueType::new(arrow::datatypes::DataType::Int64, true),
    }]
    .into();
    let fact = CatalogRelationFact::view(&need, Arc::new(view)).unwrap();
    let SqlCompileProgress::Incomplete(next) = SqlCompiler::finish(
        compilation,
        SqlFactBatch::CatalogRelations(vec![fact].into_boxed_slice()),
        &SqlCompileControl::unbounded(),
    )
    .unwrap() else {
        panic!("saved leaf need");
    };
    let need = one_need(&next);
    assert_eq!(need.relation().fqn(), "iceberg.saved.leaf");
    assert!(!need.allows_local_view_shadow());
    answer(next, "SELECT 1 AS x")
        .unwrap()
        .into_complete()
        .unwrap();
}

fn query(sql: &str) -> novarocks_sql_parser::ast::Query {
    novarocks_sql_parser::parser::parse_query(sql).unwrap()
}

#[test]
fn implicit_local_and_explicit_external_view_facts_keep_distinct_actual_identities() {
    let request = request(
        crate::fixtures::without_builtins(),
        "SELECT a.x, b.x FROM v0 a CROSS JOIN iceberg.db.v0 b",
        SqlCompileIntent::Query,
    );
    let SqlCompileProgress::Incomplete(compilation) = SqlCompiler::start(
        request.try_into_completion().unwrap(),
        &SqlCompileControl::unbounded(),
    )
    .unwrap() else {
        panic!("view needs")
    };
    let SqlNeedBatch::CatalogRelations(needs) = compilation.needs() else {
        panic!("catalog")
    };
    assert_eq!(needs.len(), 2);
    let mut local = (*definition(&needs[0], "SELECT 1 AS x")).clone();
    local.identity.catalog = novarocks_catalog_types::naming::DEFAULT_CATALOG.into();
    local.default_catalog = local.identity.catalog.as_str().into();
    assert!(needs[0].allows_local_view_shadow());
    assert!(!needs[1].allows_local_view_shadow());
    assert!(CatalogRelationFact::view(&needs[1], Arc::new(local.clone())).is_err());
    let facts = vec![
        CatalogRelationFact::view(&needs[0], Arc::new(local)).unwrap(),
        CatalogRelationFact::view(&needs[1], definition(&needs[1], "SELECT 2 AS x")).unwrap(),
    ];
    SqlCompiler::finish(
        compilation,
        SqlFactBatch::CatalogRelations(facts.into()),
        &SqlCompileControl::unbounded(),
    )
    .unwrap()
    .into_complete()
    .unwrap();
}

#[test]
fn one_statement_cannot_mix_versions_of_one_actual_view_through_different_qualifications() {
    let request = request(
        crate::fixtures::without_builtins(),
        "SELECT a.x, b.x FROM v0 a CROSS JOIN iceberg.db.v0 b",
        SqlCompileIntent::Query,
    );
    let SqlCompileProgress::Incomplete(compilation) = SqlCompiler::start(
        request.try_into_completion().unwrap(),
        &SqlCompileControl::unbounded(),
    )
    .unwrap() else {
        panic!("view needs")
    };
    let SqlNeedBatch::CatalogRelations(needs) = compilation.needs() else {
        panic!("catalog")
    };
    let mut second = (*definition(&needs[1], "SELECT 2 AS x")).clone();
    second.version = "immutable-version-2".into();
    let facts = vec![
        CatalogRelationFact::view(&needs[0], definition(&needs[0], "SELECT 1 AS x")).unwrap(),
        CatalogRelationFact::view(&needs[1], Arc::new(second)).unwrap(),
    ];
    assert!(
        matches!(SqlCompiler::finish(compilation, SqlFactBatch::CatalogRelations(facts.into()),
        &SqlCompileControl::unbounded()),
        Err(SqlCompileProgressError::Compile(SqlCompileError::Compilation(message)))
        if message.contains("different versions"))
    );
}

#[test]
fn stored_collector_semantic_refusals_reach_the_actual_view_analysis_boundary() {
    let compilation = start(DEFAULT_COMPLETION_LIMITS);
    let result = answer(
        compilation,
        "WITH a AS (SELECT x FROM b), b AS (SELECT 1 AS x) SELECT x FROM a",
    );
    assert!(matches!(
        result,
        Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(
            _
        )))
    ));
}

#[test]
fn definition_capture_freezes_exact_context_and_recognizes_replacement_before_old_body_io() {
    let installation = crate::fixtures::without_builtins();

    use novarocks_sql::compiler::SqlCapturedCatalogPreparation;
    let target = novarocks_catalog_types::naming::TableIdentity {
        catalog: "iceberg".into(),
        namespace: "db".into(),
        table: "v0".into(),
    };
    let source = SqlCapturedCatalogPreparation::try_new_definition(
        query("SELECT x FROM v0"),
        "iceberg",
        "db",
        Some(target),
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(!source.needs()[0].allows_local_view_shadow());
    let fact = CatalogRelationFact::view(
        &source.needs()[0],
        definition(
            &source.needs()[0],
            "SELECT x FROM never_observe_this_old_body",
        ),
    )
    .unwrap();
    let source = source.continue_catalog(vec![fact].into()).unwrap();
    assert!(source.needs().is_empty());
    let result = source.analyze_view_definition(
        installation.metadata(),
        installation.clone(),
        novarocks_sql::testkit::test_constant_policy(),
        None,
    );
    assert!(matches!(result, Err(SqlCompileError::Analyze(error))
        if error.kind() == novarocks_sql::analyze_error::AnalyzeErrorKind::ViewIsRecursive));
}

#[test]
fn semantic_refusal_does_not_lose_other_valid_saved_dependencies() {
    let compilation = start(DEFAULT_COMPLETION_LIMITS);
    let result = answer(compilation,
        "WITH a AS (SELECT x FROM real_table), b AS (SELECT x FROM later), later AS (SELECT 1 AS x) SELECT x FROM a").unwrap();
    let SqlCompileProgress::Incomplete(compilation) = result else {
        panic!("real dependency")
    };
    assert_eq!(one_need(&compilation).relation().table, "real_table");
    let result = answer(compilation, "SELECT 1 AS x");
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) = result else {
        panic!("stored semantic refusal");
    };
    assert_eq!(
        error.kind(),
        novarocks_sql::analyze_error::AnalyzeErrorKind::InvalidView
    );
}

#[test]
fn unsupported_saved_quoted_identifier_is_not_an_unrequested_fact_protocol_error() {
    let result = answer(
        start(DEFAULT_COMPLETION_LIMITS),
        r#"SELECT 1 AS x FROM "bad-name""#,
    );
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) = result else {
        panic!("unsupported saved identifier");
    };
    assert_eq!(
        error.kind(),
        novarocks_sql::analyze_error::AnalyzeErrorKind::UnsupportedExpression
    );
    assert!(error.stored_view_definition_source().is_some());
}

#[test]
fn dml_and_logical_explain_analyze_the_same_closed_saved_view_facts() {
    let installation = crate::fixtures::without_builtins();

    let session = || novarocks_sql::compiler::SqlSessionContext {
        current_catalog: Some("iceberg".into()),
        current_database: "db".into(),
        optimizer_settings: novarocks_sql::compiler::SessionOptimizerSettings::default(),
        sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings::default(),
    };
    let control = SqlCompileControl::unbounded();
    let mut dml = novarocks_sql::compiler::SqlDmlCatalogPreparation::try_new(
        novarocks_sql::compiler::SqlStatementInput::parsed_query(Box::new(query(
            "SELECT x FROM v0",
        ))),
        session(),
        control.clone(),
        novarocks_sql::compiler::RootDistributionRequirement::Any,
    )
    .unwrap();
    let mut logical = novarocks_sql::compiler::SqlLogicalExplainCatalog::try_new(
        query("SELECT x FROM v0"),
        session(),
        control,
    )
    .unwrap();
    for sql in ["SELECT x FROM child", "SELECT 1 AS x"] {
        let fact =
            CatalogRelationFact::view(&dml.needs()[0], definition(&dml.needs()[0], sql)).unwrap();
        dml = dml.continue_catalog(vec![fact].into()).unwrap();
        let fact =
            CatalogRelationFact::view(&logical.needs()[0], definition(&logical.needs()[0], sql))
                .unwrap();
        logical = logical.continue_catalog(vec![fact].into()).unwrap();
    }
    assert!(dml.needs().is_empty());
    assert!(logical.needs().is_empty());
    dml.analyze(
        &[],
        installation.metadata(),
        installation.clone(),
        novarocks_sql::testkit::test_constant_policy(),
    )
    .unwrap();
    assert!(
        !logical
            .finish(
                &[],
                installation.metadata(),
                installation.clone(),
                novarocks_sql::testkit::test_constant_policy(),
                novarocks_sql::compiler::SqlPlanningEnvironment::Distributed,
                novarocks_sql::compiler::ExplainLevel::Normal,
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn schema_only_continuation_rejects_an_empty_round_without_outstanding_needs() {
    let source = novarocks_sql::compiler::SqlCapturedCatalogPreparation::try_new(
        query("SELECT 1 AS x"),
        Some("iceberg"),
        "db",
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(matches!(
        source.continue_catalog(Box::default()),
        Err(SqlCompileError::InvalidRequest(_))
    ));
}

#[test]
fn exact_selection_requests_deduplicate_aliases_without_merging_current_or_other_requests() {
    let source = SqlCapturedCatalogPreparation::try_new(
        query("SELECT a.x FROM ice.db.orders a JOIN ice.db.orders FOR VERSION AS OF 10 b ON 1=1 JOIN ice.db.orders FOR VERSION AS OF 20 c ON 1=1 JOIN ice.db.orders FOR VERSION AS OF 'backup' d ON 1=1 JOIN ice.db.orders FOR TIMESTAMP AS OF TIMESTAMP '1970-01-01 00:00:01 UTC' e ON 1=1 JOIN ice.db.orders FOR VERSION AS OF 10 f ON 1=1"),
        Some("ice"), "db", SqlCompileControl::unbounded(),
    ).unwrap();
    assert_eq!(source.needs().len(), 5);
    assert_eq!(
        source
            .needs()
            .iter()
            .filter(|need| need.version().is_some())
            .count(),
        4
    );
    assert!(
        source
            .needs()
            .iter()
            .all(|need| !need.allows_local_view_shadow())
    );
}

#[test]
fn invalid_saved_selection_is_diagnosed_before_unrequested_fact_lookup() {
    use std::error::Error;
    let result = answer(
        start(DEFAULT_COMPLETION_LIMITS),
        "SELECT x FROM orders FOR TIMESTAMP AS OF 'not-a-time'",
    );
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) = result else {
        panic!("invalid saved selection")
    };
    assert_eq!(
        error.kind(),
        novarocks_sql::analyze_error::AnalyzeErrorKind::InvalidView
    );
    assert_eq!(
        error
            .source()
            .unwrap()
            .downcast_ref::<novarocks_sql::analyze_error::AnalyzeError>()
            .unwrap()
            .kind(),
        novarocks_sql::analyze_error::AnalyzeErrorKind::TypeMismatch
    );
}

#[test]
fn statement_memo_reanswers_only_the_same_pure_selection_refusal_with_the_new_need_id() {
    let first = SqlCapturedCatalogPreparation::try_new(
        query("SELECT x FROM ice.db.orders FOR VERSION AS OF 'missing'"),
        Some("ice"),
        "db",
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    let CatalogTimeTravelResolution::Rejected(original) = first.needs()[0]
        .resolve_time_travel(&selection_reference_facts())
        .unwrap()
    else {
        panic!("missing ref")
    };
    let next = SqlCapturedCatalogPreparation::try_new(
        query(
            "SELECT x FROM ice.db.other a JOIN ice.db.orders FOR VERSION AS OF 'missing' b ON 1=1",
        ),
        Some("ice"),
        "db",
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    let next_need = &next.needs()[1];
    assert_ne!(original.id(), next_need.id());
    let answer = original.selection_refusal_for(next_need).unwrap();
    assert_eq!(answer.id(), next_need.id());
    assert_eq!(answer.relation(), next_need.relation());
    assert!(original.selection_refusal_for(&next.needs()[0]).is_err());
    let current = SqlCapturedCatalogPreparation::try_new(
        query("SELECT x FROM ice.db.orders"),
        Some("ice"),
        "db",
        SqlCompileControl::unbounded(),
    )
    .unwrap();
    assert!(original.selection_refusal_for(&current.needs()[0]).is_err());
}

#[test]
fn immutable_view_version_cannot_change_its_execution_mode() {
    let sql = "SELECT x FROM iceberg.db.v0";
    let SqlCompileProgress::Incomplete(next) =
        answer(start(DEFAULT_COMPLETION_LIMITS), sql).unwrap()
    else {
        panic!("saved lookup");
    };
    let need = one_need(&next);
    let mut changed = definition(&need, sql);
    Arc::make_mut(&mut changed).execution_mode =
        novarocks_connector_types::ViewExecutionMode::Definer {
            owner: "etl".into(),
        };
    let fact = CatalogRelationFact::view(&need, changed).unwrap();
    let result = SqlCompiler::finish(
        next,
        SqlFactBatch::CatalogRelations(Box::new([fact])),
        &SqlCompileControl::unbounded(),
    );
    assert!(
        matches!(result,Err(SqlCompileProgressError::Compile(SqlCompileError::Compilation(reason))) if reason.contains("conflicting definition facts"))
    );
}

#[test]
fn blank_owner_rejects_the_outer_reference_without_preparing_the_invocation() {
    let SqlCompileProgress::Incomplete(next) =
        answer(start(DEFAULT_COMPLETION_LIMITS), "SELECT x FROM child").unwrap()
    else {
        panic!("saved lookup");
    };
    let need = one_need(&next);
    let mut view = definition(
        &need,
        "SELECT id AS x FROM TABLE(iceberg.system.table_changes('s', 't', 1 / 0, 3))",
    );
    Arc::make_mut(&mut view).execution_mode =
        novarocks_connector_types::ViewExecutionMode::Definer {
            owner: "   ".into(),
        };
    let fact = CatalogRelationFact::view(&need, view).unwrap();
    let result = SqlCompiler::finish(
        next,
        SqlFactBatch::CatalogRelations(Box::new([fact])),
        &SqlCompileControl::unbounded(),
    );
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) = result else {
        panic!("invalid definer must prevent argument preparation");
    };
    assert_eq!(
        error.kind(),
        novarocks_sql::analyze_error::AnalyzeErrorKind::PermissionDenied
    );
    assert_eq!(error.span(), Some(novarocks_sql_parser::Span::new(14, 16)));
}

#[test]
fn missing_definer_identity_is_a_contract_error() {
    let first = start(DEFAULT_COMPLETION_LIMITS);
    let need = one_need(&first);
    let mut view = definition(&need, "SELECT 1 AS x");
    Arc::make_mut(&mut view).execution_mode =
        novarocks_connector_types::ViewExecutionMode::Definer {
            owner: "etl".into(),
        };
    let fact = CatalogRelationFact::view(&need, view).unwrap();
    let result = SqlCompiler::finish(
        first,
        SqlFactBatch::CatalogRelations(Box::new([fact])),
        &SqlCompileControl::unbounded(),
    );
    let Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) = result else {
        panic!("missing owner identity");
    };
    assert_eq!(
        error.kind(),
        novarocks_sql::analyze_error::AnalyzeErrorKind::Internal
    );
    assert!(error.message().contains("Missing owner identity"));
}

#[test]
fn deep_view_definitions_compile_on_a_small_stack() {
    use super::query_shapes::{assert_complete, deep_expression, on_deep_stack};

    for shape in ["add", "case"] {
        on_deep_stack(|| {
            let request = driver_request(
                installed![Numeric, Value, Conversion],
                "SELECT x FROM v0",
                SqlCompileIntent::Query,
                false,
                SqlCompileControl::unbounded(),
                DEFAULT_COMPLETION_LIMITS,
            );
            let Ok(SqlCompileProgress::Incomplete(compilation)) = SqlCompiler::start(
                request.try_into_completion().unwrap(),
                &SqlCompileControl::unbounded(),
            ) else {
                panic!("view need");
            };
            let sql = format!(
                "SELECT {} AS x FROM (VALUES (1)) AS t(x)",
                deep_expression(shape)
            );
            assert_complete(shape, answer(compilation, &sql));
        });
    }
}

#[test]
fn captured_preparations_allow_fresh_mv_storage_only_for_current_tables_in_every_round() {
    use novarocks_sql::compiler::CatalogLookupTarget;

    // One current table, one historical read and one metadata table per round.
    fn check(source: &SqlCapturedCatalogPreparation, allowed: bool) {
        let needs = source.needs();
        assert_eq!(needs.len(), 3);
        for need in needs {
            let current = need.version().is_none()
                && matches!(need.target(), CatalogLookupTarget::Table { .. });
            assert_eq!(need.allows_fresh_mv_storage(), allowed && current);
        }
        assert!(needs.iter().any(|need| need.version().is_some()));
        assert!(
            needs
                .iter()
                .any(|need| matches!(need.target(), CatalogLookupTarget::IcebergMetadata { .. }))
        );
    }

    for allowed in [false, true] {
        let mut source = SqlCapturedCatalogPreparation::try_new_definition_with_qualifications(
            query(
                "SELECT a.x FROM outer_view a CROSS JOIN history FOR VERSION AS OF 10 b CROSS JOIN \"orders$snapshots\" c",
            ),
            "ice",
            "db",
            None,
            SqlCompileControl::unbounded(),
            crate::table_changes::qualifications("iceberg"),
        )
        .unwrap();
        if allowed {
            source = source.allow_fresh_mv_storage();
        }
        check(&source, allowed);
        let facts = source
            .needs()
            .iter()
            .map(|need| {
                if need.relation().table == "outer_view" {
                    CatalogRelationFact::view(
                        need,
                        definition(
                            need,
                            "SELECT a.x FROM base a CROSS JOIN base FOR VERSION AS OF 20 b CROSS JOIN \"base$files\" c",
                        ),
                    )
                } else {
                    CatalogRelationFact::missing(need, "absent fixture relation")
                }
                .unwrap()
            })
            .collect::<Vec<_>>();
        check(&source.continue_catalog(facts.into()).unwrap(), allowed);
    }
}
