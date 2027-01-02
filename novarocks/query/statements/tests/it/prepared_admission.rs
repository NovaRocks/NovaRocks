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
use std::sync::Arc;

use novarocks_query::{
    session_effects::{PreparedStatementEffect, SessionEffects},
    session_error::QueryServiceError,
    session_value::{PreparedStatementDefinition, PreparedStatementSnapshot},
    sql::{
        parse_single_statement,
        trino_admission::{
            AdmittedTrinoStatement, TrinoDescriptionKind, TrinoQueryAction, TrinoSessionAction,
            TrinoStatementAction, TrinoStatementPreparation, TrinoStatementSource,
            admit_trino_statement_request,
        },
    },
    statement_kind::StatementKind,
};
use novarocks_resource_group_types::QueryType;

fn admit(
    sql: &str,
    snapshot: &PreparedStatementSnapshot,
) -> Result<AdmittedTrinoStatement, QueryServiceError> {
    admit_trino_statement_request(
        Arc::from(sql),
        parse_single_statement(sql).unwrap(),
        snapshot,
    )
}

fn one_definition(name: &str, sql: &str) -> PreparedStatementSnapshot {
    PreparedStatementSnapshot::new(vec![(
        name.into(),
        PreparedStatementDefinition::new(Arc::from(sql)),
    )])
    .unwrap()
}

fn error_code(error: &QueryServiceError) -> &str {
    error.user_error().unwrap().code().as_str()
}

#[test]
fn resource_group_query_types_follow_trino_484_statements() {
    let empty = PreparedStatementSnapshot::default();
    for (sql, expected) in [
        ("SELECT 1", QueryType::Select),
        ("VALUES 1", QueryType::Select),
        (
            "WITH SESSION query_priority = 7 SELECT 1",
            QueryType::Select,
        ),
        (
            "EXPLAIN WITH SESSION query_priority = 7 SELECT 1",
            QueryType::Explain,
        ),
        (
            "EXPLAIN ANALYZE WITH SESSION query_priority = 7 SELECT 1",
            QueryType::Select,
        ),
        ("EXPLAIN DELETE FROM t", QueryType::Explain),
        ("EXPLAIN REFRESH MATERIALIZED VIEW mv", QueryType::Explain),
        ("SHOW CATALOGS", QueryType::Describe),
        ("SHOW SCHEMAS", QueryType::Describe),
        ("SHOW TABLES", QueryType::Describe),
        ("SHOW COLUMNS FROM t", QueryType::Describe),
        ("SHOW FUNCTIONS", QueryType::Describe),
        ("SHOW SESSION", QueryType::Describe),
        ("SHOW BRANCHES FROM TABLE t", QueryType::Describe),
        ("SHOW CREATE SCHEMA lake.ns", QueryType::Describe),
        ("SHOW CREATE TABLE t", QueryType::Describe),
        ("SHOW CREATE VIEW v", QueryType::Describe),
        ("SHOW CREATE MATERIALIZED VIEW mv", QueryType::Describe),
        ("SHOW STATS FOR t", QueryType::Describe),
        ("INSERT INTO t VALUES (1)", QueryType::Insert),
        ("CREATE TABLE t AS SELECT 1", QueryType::Insert),
        ("REFRESH MATERIALIZED VIEW mv", QueryType::Insert),
        ("UPDATE t SET x = 1", QueryType::Update),
        (
            "EXECUTE IMMEDIATE 'UPDATE t SET x = ?' USING 1",
            QueryType::Update,
        ),
        ("DELETE FROM t", QueryType::Delete),
        (
            "MERGE INTO dst USING src ON TRUE WHEN MATCHED THEN DELETE",
            QueryType::Merge,
        ),
        ("ANALYZE t", QueryType::Analyze),
        (
            "ALTER TABLE t EXECUTE optimize",
            QueryType::AlterTableExecute,
        ),
        (
            "ALTER MATERIALIZED VIEW mv EXECUTE optimize",
            QueryType::AlterTableExecute,
        ),
        ("CREATE TABLE t (x BIGINT)", QueryType::DataDefinition),
        ("TRUNCATE TABLE t", QueryType::DataDefinition),
        ("CALL lake.system.proc()", QueryType::DataDefinition),
        ("SET SESSION query_priority = 7", QueryType::DataDefinition),
        ("RESET SESSION query_priority", QueryType::DataDefinition),
    ] {
        let admitted = admit(sql, &empty).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        assert_eq!(admitted.query_type, Some(expected), "{sql}");
    }
}

#[test]
fn execution_classifies_the_bound_statement_and_preserves_both_sources() {
    let stored = "WITH SESSION query_priority = 7 SELECT 1";
    let snapshot = one_definition("p", stored);
    for request in [
        "EXECUTE p",
        "EXECUTE p  ",
        "EXECUTE p\n",
        "/* comment */ EXECUTE p",
        "EXECUTE IMMEDIATE 'WITH SESSION query_priority = 7 SELECT 1'",
    ] {
        let admitted = admit(request, &snapshot).unwrap();
        assert_eq!(admitted.query_type, Some(QueryType::Select), "{request}");
        assert_eq!(admitted.source.request_sql().as_ref(), request);
        assert_eq!(admitted.source.sql().as_ref(), stored);
    }

    let request = "EXECUTE IMMEDIATE 'WITH SESSION query_priority = ? SELECT 1' USING 7";
    let admitted = admit(request, &snapshot).unwrap();
    assert_eq!(admitted.query_type, Some(QueryType::Select));
    assert_eq!(admitted.source.request_sql().as_ref(), request);
    let effective = admitted.source.sql();
    assert_eq!(
        effective.as_ref(),
        "WITH SESSION query_priority = ? SELECT 1"
    );
    let parameters = admitted.parameters.unwrap();
    let [position] = parameters.positions() else {
        panic!("expected the priority parameter")
    };
    assert_eq!(&effective[position.start()..position.end()], "?");
    let value = parameters.argument_at(*position).unwrap();
    assert_eq!(&request[value.span().start()..value.span().end()], "7");
}

#[test]
fn validation_keeps_the_explain_category_and_the_inner_execution_arguments() {
    for definition in [
        "SELECT ? FROM orders LIMIT ?",
        "INSERT INTO lake.dst.report SELECT ? FROM orders LIMIT ?",
    ] {
        let snapshot = one_definition("p", definition);
        for execute in [
            "EXECUTE p".to_owned(),
            format!("EXECUTE IMMEDIATE '{definition}'"),
        ] {
            let request = format!("EXPLAIN (TYPE VALIDATE, FORMAT JSON) {execute} USING 42, 1 + 1");
            let admitted = admit(&request, &snapshot).unwrap();
            assert_eq!(admitted.query_type, Some(QueryType::Explain));
            assert_eq!(admitted.source.request_sql().as_ref(), request);
            assert_eq!(admitted.source.sql().as_ref(), definition);
            let query = match &admitted.action {
                TrinoStatementAction::Query(TrinoQueryAction::Validate(query))
                    if definition.starts_with("SELECT") =>
                {
                    query
                }
                TrinoStatementAction::Prepare(TrinoStatementPreparation::ValidateInsert(
                    insert,
                )) if definition.starts_with("INSERT") => insert.query.as_ref(),
                _ => panic!("expected a validation action for {request}"),
            };
            let parameters = admitted.parameters.unwrap();
            let [value, limit] = parameters.positions() else {
                panic!("expected value and row count parameters");
            };
            assert_eq!(value.start(), definition.find('?').unwrap());
            assert_eq!(limit.start(), definition.rfind('?').unwrap());
            assert_eq!(parameters.argument_sql().unwrap().as_ref(), request);
            for (position, expected) in [(*value, "42"), (*limit, "1 + 1")] {
                let span = parameters.argument_at(position).unwrap().span();
                assert_eq!(&request[span.start()..span.end()], expected);
            }
            let needs = parameters.contextual_needs(query);
            assert_eq!(needs.len(), 1);
            assert_eq!(needs[0].span(), *limit);
        }
    }
}

#[test]
fn validation_does_not_forward_arguments_across_an_explain_boundary() {
    for subject in ["SELECT", "INSERT INTO dst SELECT"] {
        for (expression, arguments) in [("?", " USING 7"), ("1", "")] {
            let definition = format!("EXPLAIN (TYPE VALIDATE) {subject} {expression}");
            let snapshot = one_definition("p", &definition);
            for execute in [
                "EXECUTE p".to_owned(),
                format!("EXECUTE IMMEDIATE '{definition}'"),
            ] {
                let request = format!("{execute}{arguments}");
                let result = admit(&request, &snapshot);
                if expression == "?" {
                    let error = result.unwrap_err();
                    assert_eq!(error_code(&error), "sql.admit.invalid_parameter_usage");
                    assert_eq!(
                        error.trino_statement_source().unwrap().sql().as_ref(),
                        definition
                    );
                    assert_eq!(
                        error.user_error().unwrap().location().unwrap().column() as usize,
                        definition.find(subject).unwrap() + 1
                    );
                } else {
                    let admitted = result.unwrap();
                    assert_eq!(admitted.query_type, Some(QueryType::Explain));
                    assert!(admitted.parameters.is_none());
                }
            }
        }
    }
}

#[test]
fn validation_reports_the_origin_of_the_failed_subject_or_argument() {
    let snapshot = one_definition("p", "SELECT ?");
    for (tail, code) in [
        ("SELECT ?", "sql.admit.invalid_parameter_usage"),
        ("EXECUTE absent", "sql.admit.prepared_statement_not_found"),
        ("EXECUTE p", "sql.admit.invalid_parameter_usage"),
        ("EXECUTE p USING 1, 2", "sql.admit.invalid_parameter_usage"),
        ("EXECUTE p USING ?", "sql.admit.invalid_parameter_usage"),
        (
            "EXECUTE IMMEDIATE 'SELECT ?' USING x",
            "sql.admit.expression_not_constant",
        ),
        (
            "EXECUTE IMMEDIATE 'EXECUTE p'",
            "sql.admit.unsupported_statement",
        ),
        (
            "EXECUTE IMMEDIATE 'SET SESSION query_priority = 1'",
            "sql.admit.unsupported_statement",
        ),
        (
            "EXECUTE IMMEDIATE 'DELETE FROM t'",
            "sql.admit.unsupported_statement",
        ),
    ] {
        let request = format!("EXPLAIN (TYPE VALIDATE) {tail}");
        let error = admit(&request, &snapshot).unwrap_err();
        assert_eq!(error_code(&error), code, "{request}");
    }

    let request = "EXPLAIN (TYPE VALIDATE) EXECUTE p\n USING missing_column";
    let error = admit(request, &snapshot).unwrap_err();
    assert_eq!(error_code(&error), "sql.admit.expression_not_constant");
    assert_eq!(
        error.trino_statement_source().unwrap().sql().as_ref(),
        request
    );
    assert_eq!(error.user_error().unwrap().location().unwrap().line(), 2);

    let request = "EXPLAIN (TYPE VALIDATE) EXECUTE q";
    let error = admit(request, &one_definition("q", "\n  DELETE FROM t")).unwrap_err();
    assert_eq!(error_code(&error), "sql.admit.unsupported_statement");
    let source = error.trino_statement_source().unwrap();
    assert_eq!(source.request_sql().as_ref(), request);
    assert_eq!(source.sql().as_ref(), "\n  DELETE FROM t");
    assert_eq!(error.user_error().unwrap().location().unwrap().line(), 2);
}

#[test]
fn prepare_and_deallocate_publish_the_original_name_and_replayable_definition() {
    let original = one_definition("a,=+é", "SELECT 11");
    let admitted = admit(
        r#"PREPARE "a,=+é" FROM SELECT /* retained */ ? FROM absent_table"#,
        &original,
    )
    .unwrap();
    assert_eq!(admitted.query_type, Some(QueryType::DataDefinition));
    let TrinoStatementAction::Session(TrinoSessionAction::Prepare { name, sql }) = admitted.action
    else {
        panic!("expected PREPARE session action");
    };
    assert_eq!(name, "a,=+é");
    assert_eq!(sql.as_ref(), "SELECT /* retained */ ? FROM absent_table");
    assert!(admitted.parameters.is_none());
    parse_single_statement(&sql).unwrap();
    assert!(original.get("a,=+é").is_some());
    assert_eq!(original.get("a,=+é").unwrap().sql().as_ref(), "SELECT 11");

    let mut effects = SessionEffects::prepare(name.clone(), sql.clone());
    assert!(!effects.is_empty());
    assert_eq!(
        effects.prepared_statements().cloned().collect::<Vec<_>>(),
        [PreparedStatementEffect::Added { name, sql }],
    );

    let deallocate = admit(r#"DEALLOCATE PREPARE "a,=+é""#, &original).unwrap();
    assert_eq!(deallocate.query_type, Some(QueryType::DataDefinition));
    let TrinoStatementAction::Session(TrinoSessionAction::DeallocatePrepare { name }) =
        deallocate.action
    else {
        panic!("expected DEALLOCATE PREPARE session action");
    };
    effects.append(SessionEffects::deallocate_prepare(name.clone()));
    assert_eq!(
        effects.prepared_statements().last(),
        Some(&PreparedStatementEffect::Removed { name }),
    );
    assert!(!StatementKind::Prepare.is_row_kind());
    assert!(!StatementKind::DeallocatePrepare.is_row_kind());
}

#[test]
fn named_execution_uses_an_exact_request_snapshot_and_the_effective_owner() {
    let insertion = one_definition("p", "INSERT INTO test_table VALUES (?)");
    let old = one_definition("p", "SELECT 11");
    let new = one_definition("p", "SELECT 22");
    for (snapshot, expected) in [(&old, "SELECT 11"), (&new, "SELECT 22")] {
        let result = admit("EXECUTE p", snapshot).unwrap();
        assert_eq!(result.source.sql().as_ref(), expected);
        assert!(matches!(
            result.action,
            TrinoStatementAction::Query(TrinoQueryAction::Read(_))
        ));
    }
    let result = admit("EXECUTE p USING CAST(NULL AS BIGINT)", &insertion).unwrap();
    assert_eq!(result.query_type, Some(QueryType::Insert));
    assert_eq!(
        result.source.sql().as_ref(),
        "INSERT INTO test_table VALUES (?)"
    );
    assert!(matches!(
        result.action,
        TrinoStatementAction::Prepare(TrinoStatementPreparation::Insert(_))
    ));
    let parameters = result.parameters.unwrap();
    assert_eq!(parameters.positions().len(), 1);
    let arg = parameters.argument_at(parameters.positions()[0]).unwrap();
    let arg_sql = parameters.argument_sql().unwrap();
    assert_eq!(
        &arg_sql[arg.span().start()..arg.span().end()],
        "CAST(NULL AS BIGINT)"
    );
    for sql in [
        "EXECUTE P",
        "DEALLOCATE PREPARE P",
        "DESCRIBE INPUT P",
        "DESCRIBE OUTPUT P",
    ] {
        let error = admit(sql, &insertion).unwrap_err();
        assert_eq!(
            error_code(&error),
            "sql.admit.prepared_statement_not_found",
            "{sql}"
        );
        assert!(error.user_error().unwrap().location().is_none());
    }
}

#[test]
fn description_keeps_unbound_parameters_and_the_original_target_action() {
    let write = one_definition("p", "INSERT INTO test_table VALUES (?)");
    for (sql, expected) in [
        ("DESCRIBE INPUT p", TrinoDescriptionKind::Input),
        ("DESCRIBE OUTPUT p", TrinoDescriptionKind::Output),
    ] {
        let result = admit(sql, &write).unwrap();
        assert_eq!(result.query_type, Some(QueryType::Describe), "{sql}");
        let parameters = result.parameters.unwrap();
        assert!(parameters.is_description());
        assert_eq!(parameters.positions().len(), 1);
        let TrinoStatementAction::Describe(action) = result.action else {
            panic!("expected description action");
        };
        assert_eq!(action.kind, expected);
        assert!(matches!(
            *action.target,
            TrinoStatementAction::Prepare(TrinoStatementPreparation::Insert(_))
        ));
    }

    let sql = "DESCRIBE OUTPUT (WITH t(x) AS (VALUES ?) SELECT x, ? FROM t)";
    let result = admit(sql, &PreparedStatementSnapshot::default()).unwrap();
    assert_eq!(result.query_type, Some(QueryType::Describe));
    assert_eq!(result.source.sql().as_ref(), sql);
    let parameters = result.parameters.unwrap();
    assert!(parameters.is_description());
    assert_eq!(parameters.positions().len(), 2);
    assert!(StatementKind::DescribeInput.is_row_kind());
    assert!(StatementKind::DescribeOutput.is_row_kind());
}

#[test]
fn application_distinguishes_bad_bindings_and_persistent_definitions() {
    let empty = PreparedStatementSnapshot::default();
    for (sql, code) in [
        ("SELECT ?", "sql.admit.invalid_parameter_usage"),
        (
            "EXECUTE IMMEDIATE 'SELECT ?, ?' USING 1",
            "sql.admit.invalid_parameter_usage",
        ),
        (
            "EXECUTE IMMEDIATE 'SELECT ?' USING 1, 2",
            "sql.admit.invalid_parameter_usage",
        ),
        (
            "EXECUTE IMMEDIATE 'SELECT ?' USING ?",
            "sql.admit.invalid_parameter_usage",
        ),
        (
            "EXECUTE IMMEDIATE 'SELECT ?' USING x",
            "sql.admit.expression_not_constant",
        ),
        (
            "PREPARE p FROM PREPARE q FROM SELECT 1",
            "sql.admit.unsupported_statement",
        ),
        (
            "PREPARE p FROM EXECUTE q",
            "sql.admit.unsupported_statement",
        ),
        (
            "PREPARE p FROM DEALLOCATE PREPARE q",
            "sql.admit.unsupported_statement",
        ),
        (
            "CREATE VIEW v AS SELECT ?",
            "sql.admit.unsupported_statement",
        ),
        (
            "CREATE MATERIALIZED VIEW v AS SELECT ?",
            "sql.admit.unsupported_statement",
        ),
        (
            "EXECUTE IMMEDIATE 'CREATE VIEW v AS SELECT ?' USING 1",
            "sql.admit.unsupported_statement",
        ),
        ("SET PATH lake.s", "sql.admit.unsupported_statement"),
        (
            "EXPLAIN ANALYZE DELETE FROM t",
            "sql.admit.unsupported_statement",
        ),
    ] {
        assert_eq!(error_code(&admit(sql, &empty).unwrap_err()), code, "{sql}");
    }
    for sql in [
        "CREATE VIEW v AS SELECT 1",
        "CREATE MATERIALIZED VIEW v AS SELECT 1",
        "ALTER MATERIALIZED VIEW mv EXECUTE optimize",
        "EXECUTE IMMEDIATE 'SELECT ?' USING CAST(NULL AS BIGINT)",
    ] {
        admit(sql, &empty).unwrap();
    }
}

#[test]
fn diagnostics_carry_the_source_of_the_reported_coordinate() {
    let outer = "/* é😀 */ EXECUTE IMMEDIATE 'SELECT ?, ?' USING 1";
    let missing = admit(outer, &PreparedStatementSnapshot::default()).unwrap_err();
    let source = missing.trino_statement_source().unwrap();
    assert_eq!(source.request_sql().as_ref(), outer);
    assert_eq!(source.sql().as_ref(), "SELECT ?, ?");
    let anchor = source.immediate_literal_span().unwrap();
    assert_eq!(&outer[anchor.start()..anchor.end()], "'SELECT ?, ?'");
    assert_eq!(
        missing.user_error().unwrap().location().unwrap().column(),
        1
    );

    let outer = "EXECUTE p
USING /* é😀 */ missing_column";
    let supplied = admit(outer, &one_definition("p", "SELECT ?")).unwrap_err();
    let source = supplied.trino_statement_source().unwrap();
    assert_eq!(source.sql().as_ref(), outer);
    assert!(source.immediate_literal_span().is_none());
    assert_eq!(supplied.user_error().unwrap().location().unwrap().line(), 2);
    let reused =
        supplied.with_trino_statement_source(TrinoStatementSource::request(Arc::from("SELECT ?")));
    assert_eq!(
        reused.trino_statement_source().unwrap().sql().as_ref(),
        outer
    );

    let named = admit(
        "EXECUTE p",
        &one_definition(
            "p",
            "
 SELECT ?",
        ),
    )
    .unwrap_err();
    let source = named.trino_statement_source().unwrap();
    assert_eq!(
        source.sql().as_ref(),
        "
 SELECT ?"
    );
    assert_eq!(source.request_sql().as_ref(), "EXECUTE p");
    assert!(source.immediate_literal_span().is_none());
    assert_eq!(named.user_error().unwrap().location().unwrap().line(), 2);
}

#[test]
fn selected_named_source_retains_only_its_definition_after_snapshot_exit() {
    let selected = Arc::<str>::from("SELECT ?");
    let other = Arc::<str>::from("SELECT 1");
    let selected_text = Arc::downgrade(&selected);
    let other_text = Arc::downgrade(&other);
    let snapshot = PreparedStatementSnapshot::new(vec![
        (
            "selected".into(),
            PreparedStatementDefinition::new(selected),
        ),
        ("other".into(), PreparedStatementDefinition::new(other)),
    ])
    .unwrap();
    let error = admit("EXECUTE selected", &snapshot).unwrap_err();
    let error_alias = error.clone();
    drop(snapshot);
    assert!(other_text.upgrade().is_none());
    assert_eq!(selected_text.upgrade().as_deref(), Some("SELECT ?"));
    drop(error);
    assert!(selected_text.upgrade().is_some());
    drop(error_alias);
    assert!(selected_text.upgrade().is_none());
}

#[test]
fn stored_sql_keeps_with_session_assignments_for_each_current_execution_or_description() {
    let sql = "WITH SESSION enable_dynamic_filtering = false SELECT 1";
    let prepare = admit(
        &format!("PREPARE p FROM {sql}"),
        &PreparedStatementSnapshot::default(),
    )
    .unwrap();
    let TrinoStatementAction::Session(TrinoSessionAction::Prepare { sql: stored, .. }) =
        prepare.action
    else {
        panic!("expected an unevaluated definition")
    };
    let snapshot = one_definition("p", &stored);
    for source in [
        "EXECUTE p",
        "DESCRIBE INPUT p",
        "DESCRIBE OUTPUT p",
        &format!("EXECUTE IMMEDIATE '{sql}'"),
    ] {
        let statement = admit(source, &snapshot).unwrap();
        let target = match statement.action {
            TrinoStatementAction::Describe(description) => *description.target,
            action => action,
        };
        let TrinoStatementAction::Query(TrinoQueryAction::Read(query)) = target else {
            panic!("expected original query for {source}")
        };
        assert_eq!(query.session_properties.len(), 1);
        assert_eq!(
            query.session_properties[0].name.parts[0].value,
            "enable_dynamic_filtering"
        );
    }
}

#[tokio::test]
async fn an_execute_grant_does_not_freeze_the_later_table_decision() {
    use novarocks_access_control::{AccessError, CatalogAction, SystemAction, TableName};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_query::{
        identity::StatementIdentity, session::StatementSessionRequest, session_value::SessionValue,
    };
    let (_, service, _) = super::fixtures::governed_control();
    let policy = Arc::new(TestPolicy::default());
    let id = service.mint_client_query_id();
    let value = SessionValue::try_new(
        None,
        None,
        vec![],
        None,
        novarocks_result_types::ClientPresentationFamily::TrinoJson(
            novarocks_result_types::TrinoJsonFacts::default(),
        ),
    )
    .unwrap()
    .with_prepared_statements(one_definition("p", "SELECT amount FROM lake.sales.orders"));
    let request = StatementSessionRequest::new(
        id.clone(),
        StatementIdentity::declared("alice").unwrap(),
        value,
        policy.clone(),
    );
    let access = request.access();
    request
        .execution_authorization()
        .check(&access, &Default::default())
        .await
        .unwrap();
    let (_, _, value) = request.into_parts();
    let prepared = admit("EXECUTE p", value.prepared_statements()).unwrap();
    assert_eq!(
        prepared.source.sql().as_ref(),
        "SELECT amount FROM lake.sales.orders"
    );
    policy.decide(|_, _| Err(AccessError::Denied("revoked".into())));
    let table = TableName::new("sales", "orders");
    let columns = std::collections::BTreeSet::from(["amount".to_owned()]);
    assert_eq!(
        access
            .check_select_from_columns("lake", table.clone(), None, columns.clone())
            .await,
        Err(AccessError::Denied("revoked".into()))
    );
    assert_eq!(
        policy.calls(),
        [
            (
                access.subject.clone(),
                Call::System(SystemAction::ExecuteQuery(id.as_str().into()))
            ),
            (
                access.subject,
                Call::Catalog(
                    "lake".into(),
                    CatalogAction::SelectFromColumns {
                        table,
                        branch: None,
                        columns
                    }
                )
            ),
        ]
    );
}
