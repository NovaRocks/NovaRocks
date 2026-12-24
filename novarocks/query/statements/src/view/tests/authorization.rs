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

use super::*;
use crate::view::{CreateViewCommand, PreparedViewTransfer};
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_types::ViewExecutionMode;
use novarocks_failure_types::{SharedFailureCause, connector_reason::COMMIT_TRANSACTION_CONFLICT};
use novarocks_sql_parser::ast::TrinoCreateView;
use std::sync::Arc;

pub(super) fn admitted_create<'a>(
    source: &'a str,
    node: &'a TrinoCreateView,
) -> Result<ViewCommand<'a>, crate::session_error::QueryServiceError> {
    ViewCommand::trino_create(source, node, "EffectiveUser".into())
}

fn definer(name: &str) -> ViewExecutionMode {
    ViewExecutionMode::Definer { owner: name.into() }
}

fn prepare_create(
    service: &QueryViewService,
    engine: &FakeViewEngine,
    sql: &str,
    mode: ViewExecutionMode,
) -> Result<ViewStatementResult, CommandError> {
    let TrinoStatement::CreateView(node) = crate::sql::parse_single_statement(sql).unwrap() else {
        panic!("expected CREATE VIEW");
    };
    service.execute_command(
        engine,
        ViewCommand::Create(CreateViewCommand {
            source: sql,
            execution_mode: mode,
            span: node.span,
            name: &node.name,
            query: &node.query,
            raw_query: &sql[node.query.span.start()..node.query.span.end()],
            comment: node.comment.as_deref(),
            or_replace: node.replace,
            if_not_exists: node.not_exists,
        }),
        context(None, "db"),
    )
}

fn pending_create(
    service: &QueryViewService,
    engine: &FakeViewEngine,
    sql: &str,
    mode: ViewExecutionMode,
) -> PendingViewCreation {
    let ViewStatementResult::PendingCreate(pending) =
        prepare_create(service, engine, sql, mode).unwrap()
    else {
        panic!("expected a creation awaiting analysis");
    };
    *pending
}

fn create(service: &QueryViewService, engine: &FakeViewEngine, sql: &str, mode: ViewExecutionMode) {
    let create =
        analyze_create(service, engine, pending_create(service, engine, sql, mode)).unwrap();
    service
        .publish_create(engine, create, sql, connector_context())
        .unwrap();
}

fn prepare_transfer(
    service: &QueryViewService,
    engine: &FakeViewEngine,
    sql: &str,
) -> Result<PreparedViewTransfer, CommandError> {
    let TrinoStatement::SetAuthorization(node) = crate::sql::parse_single_statement(sql).unwrap()
    else {
        panic!("expected SET AUTHORIZATION");
    };
    let result = service.execute_command(
        engine,
        ViewCommand::SetAuthorization {
            source: sql,
            node: &node,
        },
        context(None, "db"),
    )?;
    let ViewStatementResult::PreparedTransfer(prepared) = result else {
        panic!("expected a transfer awaiting authorization");
    };
    Ok(*prepared)
}

fn show(service: &QueryViewService, engine: &FakeViewEngine, name: &str) -> String {
    let sql = format!("SHOW CREATE VIEW {name}");
    let ViewStatementResult::Definition { ddl, .. } =
        declarations::execute(service, engine, &sql).unwrap()
    else {
        panic!("expected a view definition");
    };
    ddl
}

fn external() -> ViewTarget {
    ViewTarget {
        catalog: "ice".into(),
        database: "db".into(),
        view: "v".into(),
    }
}

fn local(service: &QueryViewService) -> Arc<novarocks_sql::planning::catalog::SqlViewDefinition> {
    service
        .catalog_snapshot()
        .unwrap()
        .get(&TableIdentity::new("default_catalog", "db", "v"))
        .unwrap()
        .clone()
}

#[test]
fn create_if_absent_classifies_without_loading_an_existing_definition() {
    let service = QueryViewService::new();
    let sql = "CREATE VIEW IF NOT EXISTS ice.db.v AS SELECT * FROM absent";
    // A plain view without a loadable Trino definition is still a view.
    for (object, label) in [
        (ViewObject::View { uuid: None }, None),
        (ViewObject::MaterializedView, Some("Materialized view")),
        (ViewObject::Table, Some("Table")),
    ] {
        let engine = FakeViewEngine {
            observed_object: Some(object),
            ..Default::default()
        };
        let result = prepare_create(&service, &engine, sql, definer("author"));
        if let Some(label) = label {
            let error = result.unwrap_err();
            let user = error.user_error().unwrap();
            assert_eq!(user.code().as_str(), "sql.admit.table_already_exists");
            assert_eq!(
                user.message(),
                format!("{label} already exists: 'ice.db.v'")
            );
        } else {
            assert!(matches!(result.unwrap(), ViewStatementResult::Ok));
        }
        assert!(
            matches!(engine.observations.lock().unwrap().as_slice(), [(target, ViewObservation::CreateIfAbsent)] if target == &external())
        );
        assert_eq!(*engine.analyzed_count.lock().unwrap(), 0);
        assert!(engine.created.lock().unwrap().is_empty());
    }

    let engine = FakeViewEngine::default();
    create(
        &service,
        &engine,
        "CREATE VIEW IF NOT EXISTS ice.db.v AS SELECT 1 AS x",
        definer("Author"),
    );
    assert_eq!(*engine.analyzed_count.lock().unwrap(), 1);
    assert_eq!(
        engine.created.lock().unwrap()[0].execution_mode,
        definer("Author")
    );
    assert_eq!(
        show(&service, &engine, "ice.db.v"),
        "CREATE VIEW ice.db.v SECURITY DEFINER AS\nSELECT 1 AS x"
    );
    create(
        &service,
        &engine,
        "CREATE OR REPLACE VIEW ice.db.v AS SELECT 2 AS y",
        ViewExecutionMode::Invoker,
    );
    assert_eq!(engine.observations.lock().unwrap().len(), 1);
    assert_eq!(
        engine.created.lock().unwrap()[1].execution_mode,
        ViewExecutionMode::Invoker
    );
    assert_eq!(
        show(&service, &engine, "ice.db.v"),
        "CREATE VIEW ice.db.v SECURITY INVOKER AS\nSELECT 2 AS y"
    );
}

#[test]
fn transfer_resolves_a_plain_view_before_checking_the_principal() {
    let service = QueryViewService::new();
    for observed_object in [
        None,
        Some(ViewObject::MaterializedView),
        Some(ViewObject::Table),
    ] {
        let engine = FakeViewEngine {
            observed_object,
            ..Default::default()
        };
        for principal in ["ROLE staff", "USER \"  \"", "someone"] {
            let sql = format!("ALTER VIEW ice.db.v SET AUTHORIZATION {principal}");
            let error = prepare_transfer(&service, &engine, &sql).unwrap_err();
            assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.analyze.unknown_table"
            );
        }
        assert!(engine.transfers.lock().unwrap().is_empty());
    }

    let engine = FakeViewEngine {
        observed_object: Some(ViewObject::View {
            uuid: Some([8; 16]),
        }),
        ..Default::default()
    };
    for target in [
        "v",
        "system.metadata.catalogs",
        "ice.information_schema.tables",
    ] {
        let sql = format!("ALTER VIEW {target} SET AUTHORIZATION ROLE staff");
        let error = prepare_transfer(&service, &engine, &sql).unwrap_err();
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.analyze.unknown_table"
        );
    }
    assert!(engine.observations.lock().unwrap().is_empty());
    for (principal, expected) in [
        ("ROLE staff", "sql.analyze.unsupported_query_shape"),
        ("ROLE \"  \"", "sql.analyze.unsupported_query_shape"),
        ("USER \"  \"", "sql.analyze.invalid_argument"),
        ("\"  \"", "sql.analyze.invalid_argument"),
    ] {
        let sql = format!("ALTER VIEW ice.db.v SET AUTHORIZATION {principal}");
        let error = prepare_transfer(&service, &engine, &sql).unwrap_err();
        assert_eq!(error.user_error().unwrap().code().as_str(), expected);
    }
    assert!(engine.transfers.lock().unwrap().is_empty());
}

#[test]
fn transfer_publishes_only_after_preparation_with_the_original_uuid_and_literal_name() {
    let service = QueryViewService::new();
    for (principal, owner) in [("MiXeD", "MiXeD"), ("USER \" Dana \"", " Dana ")] {
        let engine = FakeViewEngine {
            observed_object: Some(ViewObject::View {
                uuid: Some([9; 16]),
            }),
            ..Default::default()
        };
        let sql = format!("ALTER VIEW ice.db.v SET AUTHORIZATION {principal}");
        let transfer = prepare_transfer(&service, &engine, &sql).unwrap();
        assert!(
            matches!(engine.observations.lock().unwrap().as_slice(), [(target, ViewObservation::Transfer)] if target == &external())
        );
        assert_eq!(transfer.target, external());
        assert_eq!(transfer.owner, owner);
        assert!(engine.transfers.lock().unwrap().is_empty());
        service
            .publish_transfer(&engine, transfer, &sql, connector_context())
            .unwrap();
        assert_eq!(
            engine.transfers.lock().unwrap().as_slice(),
            &[(external(), [9; 16], owner.to_owned())]
        );
    }
}

#[test]
fn transfer_projects_only_known_uncommitted_catalog_refusals() {
    use ConnectorMutationFailureKind::{Conflict, NotFound, Unsupported};
    use StatementExternalEffectDisposition::{CommitUnknown, KnownUncommitted};
    use std::error::Error;

    let service = QueryViewService::new();
    let sql = "-- original SQL\n  ALTER VIEW ice.db.v SET AUTHORIZATION USER Dana";
    for (failure, code) in [
        (Unsupported, Some("sql.analyze.unsupported_query_shape")),
        (NotFound, Some("sql.analyze.unknown_table")),
        (Conflict, None),
    ] {
        let cause = SharedFailureCause::new(ViewMutationRefusal(ConnectorMutationFailure::new(
            failure,
            "catalog refusal",
        )));
        for disposition in [KnownUncommitted, CommitUnknown] {
            let original = CommandError::from_failure_cause(cause.clone())
                .with_external_effect_disposition(Some(disposition));
            let engine = FakeViewEngine {
                observed_object: Some(ViewObject::View {
                    uuid: Some([5; 16]),
                }),
                mutation_error: Some(original.clone()),
                ..Default::default()
            };
            let prepared = prepare_transfer(&service, &engine, sql).unwrap();
            let error = service
                .publish_transfer(&engine, prepared, sql, connector_context())
                .unwrap_err();
            assert_eq!(engine.transfers.lock().unwrap().len(), 1);
            assert_eq!(error.external_effect_disposition(), Some(disposition));
            if disposition == CommitUnknown {
                assert_eq!(error, original);
            } else if let Some(code) = code {
                assert_eq!(error.failure_cause(), Some(&cause));
                let user = error.user_error().unwrap();
                assert_eq!(user.code().as_str(), code);
                let location = user.location().unwrap();
                assert_eq!((location.line(), location.column()), (2, 3));
            } else {
                let replacement = execute_refused_view_command(
                    "CREATE OR REPLACE VIEW v AS SELECT 2 AS x",
                    original,
                );
                for refusal in [error, replacement] {
                    assert_eq!(
                        refusal.execution_failure().unwrap().fact().reason(),
                        COMMIT_TRANSACTION_CONFLICT
                    );
                    let wrapper = refusal.failure_cause().unwrap().source().unwrap();
                    assert_eq!(
                        wrapper
                            .source()
                            .unwrap()
                            .downcast_ref::<SharedFailureCause>(),
                        Some(&cause)
                    );
                }
            }
        }
    }
}

#[test]
fn local_transfer_changes_only_the_owner_and_leaves_prior_snapshots_immutable() {
    let service = QueryViewService::new();
    let engine = FakeViewEngine::default();
    let sql = "CREATE VIEW db.v COMMENT 't''s' AS SELECT /* original */ 1 AS x";
    create(&service, &engine, sql, definer("creator"));
    let initial = local(&service);
    let expected = "CREATE VIEW default_catalog.db.v COMMENT 't''s' SECURITY DEFINER AS\nSELECT /* original */ 1 AS x";
    assert_eq!(show(&service, &engine, "v"), expected);
    assert_eq!(initial.execution_mode, definer("creator"));
    let conditional = "CREATE VIEW IF NOT EXISTS default_catalog.db.v AS SELECT * FROM absent";
    assert!(matches!(
        prepare_create(&service, &engine, conditional, ViewExecutionMode::Invoker).unwrap(),
        ViewStatementResult::Ok
    ));
    assert_eq!(*engine.analyzed_count.lock().unwrap(), 1);
    assert!(Arc::ptr_eq(&initial, &local(&service)));

    let sql = "ALTER VIEW default_catalog.db.v SET AUTHORIZATION USER DaNa";
    let transfer = prepare_transfer(&service, &engine, sql).unwrap();
    assert_eq!(transfer.owner, "DaNa");
    assert!(Arc::ptr_eq(&initial, &local(&service)));
    service
        .publish_transfer(&engine, transfer, sql, connector_context())
        .unwrap();
    let transferred = local(&service);
    let mut expected_declaration = (*initial).clone();
    expected_declaration.execution_mode = definer("DaNa");
    assert_eq!(*transferred, expected_declaration);
    assert_eq!(initial.execution_mode, definer("creator"));
    assert_eq!(show(&service, &engine, "db.v"), expected);
    let same_owner = prepare_transfer(&service, &engine, sql).unwrap();
    service
        .publish_transfer(&engine, same_owner, sql, connector_context())
        .unwrap();
    assert!(Arc::ptr_eq(&transferred, &local(&service)));

    create(
        &service,
        &engine,
        "CREATE OR REPLACE VIEW v AS SELECT 2 AS y",
        ViewExecutionMode::Invoker,
    );
    let replaced = local(&service);
    assert_eq!(replaced.execution_mode, ViewExecutionMode::Invoker);
    assert_ne!(replaced.version, transferred.version);
    assert_eq!(
        show(&service, &engine, "default_catalog.db.v"),
        "CREATE VIEW default_catalog.db.v SECURITY INVOKER AS\nSELECT 2 AS y"
    );
    // INVOKER is rejected at publication, after the caller checks authorization.
    let invoker = prepare_transfer(&service, &engine, sql).unwrap();
    let error = service
        .publish_transfer(&engine, invoker, sql, connector_context())
        .unwrap_err();
    assert_eq!(
        error.user_error().unwrap().code().as_str(),
        "sql.analyze.unsupported_query_shape"
    );
    assert!(Arc::ptr_eq(&replaced, &local(&service)));
    assert!(engine.observations.lock().unwrap().is_empty());
    assert!(engine.transfers.lock().unwrap().is_empty());
    assert!(engine.created.lock().unwrap().is_empty());
}

#[test]
fn local_publication_rechecks_conditional_create_and_transfer_identity_under_the_write_lock() {
    let service = QueryViewService::new();
    let engine = FakeViewEngine::default();
    let sql = "CREATE VIEW IF NOT EXISTS v AS SELECT 1 AS x";
    let pending = pending_create(&service, &engine, sql, definer("pending"));
    create(
        &service,
        &engine,
        "CREATE VIEW v AS SELECT 2 AS y",
        definer("first"),
    );
    let first = local(&service);
    // Analysis still uses the snapshot in which the view was absent.
    let pending = analyze_create(&service, &engine, pending).unwrap();
    service
        .publish_create(&engine, pending, sql, connector_context())
        .unwrap();
    assert!(Arc::ptr_eq(&first, &local(&service)));

    let sql = "ALTER VIEW v SET AUTHORIZATION Dana";
    let pending = prepare_transfer(&service, &engine, sql).unwrap();
    create(
        &service,
        &engine,
        "CREATE OR REPLACE VIEW v AS SELECT 3 AS z",
        definer("replacement"),
    );
    let replacement = local(&service);
    assert_eq!(replacement.execution_mode, definer("replacement"));
    service
        .publish_transfer(&engine, pending, sql, connector_context())
        .unwrap();
    let current = local(&service);
    assert_eq!(current.version, replacement.version);
    assert_eq!(current.execution_mode, definer("Dana"));

    let replace_sql = "CREATE OR REPLACE VIEW v AS SELECT 5 AS x";
    let stale_replacement = pending_create(&service, &engine, replace_sql, definer("stale"));
    let removed = prepare_transfer(&service, &engine, sql).unwrap();
    let stale = prepare_transfer(&service, &engine, sql).unwrap();
    declarations::execute(&service, &engine, "DROP VIEW v").unwrap();
    let error = service
        .publish_transfer(&engine, removed, sql, connector_context())
        .unwrap_err();
    assert_eq!(
        error.user_error().unwrap().code().as_str(),
        "sql.analyze.unknown_table"
    );
    create(
        &service,
        &engine,
        "CREATE VIEW v AS SELECT 4 AS x",
        definer("new"),
    );
    let recreated = local(&service);
    let error = service
        .publish_transfer(&engine, stale, sql, connector_context())
        .unwrap_err();
    assert_eq!(
        error.execution_failure().unwrap().fact().reason(),
        COMMIT_TRANSACTION_CONFLICT
    );
    // Another statement replaced the object between admission and analysis. The
    // UUID observed with the captured snapshot still decides the publication.
    let stale_replacement = analyze_create(&service, &engine, stale_replacement).unwrap();
    let error = service
        .publish_create(&engine, stale_replacement, replace_sql, connector_context())
        .unwrap_err();
    assert_eq!(
        error.execution_failure().unwrap().fact().reason(),
        COMMIT_TRANSACTION_CONFLICT
    );
    assert!(Arc::ptr_eq(&recreated, &local(&service)));
}

#[test]
fn create_with_properties_is_still_unsupported() {
    let sql = "CREATE VIEW v WITH (a = 1) AS SELECT 1 AS x";
    let TrinoStatement::CreateView(node) = crate::sql::parse_single_statement(sql).unwrap() else {
        panic!("expected CREATE VIEW");
    };
    let Err(error) = admitted_create(sql, &node) else {
        panic!("unexpected view properties");
    };
    assert_eq!(
        error.user_error().unwrap().code().as_str(),
        "sql.admit.unsupported_statement"
    );
}

#[test]
fn create_security_defaults_to_the_effective_user_and_invoker_has_no_owner() {
    for (clause, expected) in [
        ("", definer("EffectiveUser")),
        ("SECURITY DEFINER", definer("EffectiveUser")),
        ("SECURITY INVOKER", ViewExecutionMode::Invoker),
    ] {
        let sql = format!("CREATE VIEW v {clause} AS SELECT 1 AS x");
        let TrinoStatement::CreateView(node) = crate::sql::parse_single_statement(&sql).unwrap()
        else {
            panic!("expected CREATE VIEW");
        };
        let ViewCommand::Create(command) = admitted_create(&sql, &node).unwrap() else {
            panic!("expected CREATE VIEW command");
        };
        assert_eq!(command.execution_mode, expected);
    }
}
