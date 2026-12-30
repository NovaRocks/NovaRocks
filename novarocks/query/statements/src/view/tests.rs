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

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::api::{CommandError, StatementExternalEffectDisposition};
use crate::persisted_query_definition::{PersistedQueryDefinition, PersistedQueryDialect};
use crate::view::ViewCommand;
use crate::view::{
    CreateExternalViewRequest, PendingViewCreation, PreparedViewCreation, ResolvedExternalView,
    ViewColumnDefinition, ViewEngine, ViewObject, ViewObservation, ViewRequestContext, ViewService,
    ViewStatementResult, ViewTarget,
};
use crate::view_service::QueryViewService;
use novarocks_connector_api::connector::{
    ConnectorMutationFailure, ConnectorMutationFailureKind, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorObjectKind, ConnectorStorageTableIdentifier};
use novarocks_resource_api::stop::StopSource;
use novarocks_sql_parser::ast::{Query, SetExpr, ShowCreateKind, TrinoStatement};

#[derive(Default)]
struct FakeViewEngine {
    analyze_local_sql: bool,
    tables: Mutex<HashSet<ViewTarget>>,
    views: Mutex<HashMap<ViewTarget, ResolvedExternalView>>,
    observed_object: Option<ViewObject>,
    observations: Mutex<Vec<(ViewTarget, ViewObservation)>>,
    transfers: Mutex<Vec<(ViewTarget, [u8; 16], String)>>,
    created: Mutex<Vec<CreateExternalViewRequest>>,
    analyzed_count: Mutex<usize>,
    mutation_error: Option<CommandError>,
}

impl FakeViewEngine {
    fn insert_view(&self, target: ViewTarget, sql: &str, default_database: &str) {
        let definition = PersistedQueryDefinition::new(
            sql,
            PersistedQueryDialect::Trino,
            &target.catalog,
            default_database,
        )
        .unwrap();
        self.views.lock().unwrap().insert(
            target,
            ResolvedExternalView {
                execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
                definition,
                comment: None,
                properties: HashMap::new(),
            },
        );
    }
}

impl ViewEngine for FakeViewEngine {
    fn observe_view(
        &self,
        target: &ViewTarget,
        purpose: ViewObservation,
        _context: &ConnectorRequestContext,
    ) -> Result<Option<ViewObject>, CommandError> {
        self.observations
            .lock()
            .unwrap()
            .push((target.clone(), purpose));
        if let Some(object) = &self.observed_object {
            return Ok(Some(object.clone()));
        }
        if self.views.lock().unwrap().contains_key(target) {
            return Ok(Some(ViewObject::View {
                uuid: matches!(purpose, ViewObservation::Transfer).then_some([7; 16]),
            }));
        }
        Ok(self
            .tables
            .lock()
            .unwrap()
            .contains(target)
            .then_some(ViewObject::Table))
    }

    fn set_view_owner(
        &self,
        target: &ViewTarget,
        expected_uuid: [u8; 16],
        owner: &str,
        _context: &ConnectorRequestContext,
    ) -> Result<(), CommandError> {
        self.transfers
            .lock()
            .unwrap()
            .push((target.clone(), expected_uuid, owner.to_owned()));
        match &self.mutation_error {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }

    fn create_external_view(
        &self,
        request: CreateExternalViewRequest,
        _context: &ConnectorRequestContext,
    ) -> Result<(), crate::api::CommandError> {
        if let Some(error) = &self.mutation_error {
            return Err(error.clone());
        }
        if self.tables.lock().unwrap().contains(&request.target) {
            return Err(format!(
                "a table named {}.{}.{} already exists",
                request.target.catalog, request.target.database, request.target.view
            )
            .into());
        }
        let mut views = self.views.lock().unwrap();
        if views.contains_key(&request.target) && !request.or_replace && !request.if_not_exists {
            return Err(format!(
                "view already exists: {}.{}.{}",
                request.target.catalog, request.target.database, request.target.view
            )
            .into());
        }
        views.insert(
            request.target.clone(),
            ResolvedExternalView {
                execution_mode: request.execution_mode.clone(),
                definition: request.definition.clone(),
                comment: request.comment.clone(),
                properties: request.properties.iter().cloned().collect(),
            },
        );
        drop(views);
        self.created.lock().unwrap().push(request);
        Ok(())
    }

    fn drop_external_view(
        &self,
        target: &ViewTarget,
        _context: &ConnectorRequestContext,
        policy: novarocks_connector_types::DropPolicy,
    ) -> Result<(), crate::api::CommandError> {
        if let Some(error) = &self.mutation_error {
            return Err(error.clone());
        }
        if self.views.lock().unwrap().remove(target).is_some()
            || policy == novarocks_connector_types::DropPolicy::NoOpIfMissing
        {
            Ok(())
        } else {
            Err(format!(
                "unknown view: {}.{}.{}",
                target.catalog, target.database, target.view
            )
            .into())
        }
    }

    fn load_external_view(
        &self,
        target: &ViewTarget,
        _context: &ConnectorRequestContext,
    ) -> Result<Option<ResolvedExternalView>, crate::api::CommandError> {
        Ok(self.views.lock().unwrap().get(target).cloned())
    }

    fn analyze_view_definition(
        &self,
        preparation: novarocks_sql::compiler::SqlCapturedCatalogPreparation,
        _statement_session: Option<&novarocks_sql::sql_mode::StatementSessionEnvironment>,
    ) -> Result<crate::view::ViewAnalysis, novarocks_sql::compiler::SqlCompileError> {
        *self.analyzed_count.lock().unwrap() += 1;
        if self.analyze_local_sql {
            return declarations::analyze_local_definition(preparation)
                .map(|columns| (columns, vec![], Default::default()));
        }
        Ok((
            vec![ViewColumnDefinition {
                name: "c1".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    true,
                ),
            }],
            vec![],
            Default::default(),
        ))
    }
}

/// Run the steps between admission and publication: resolve the definition
/// against the snapshot the creation captured, then analyze it.
fn analyze_create(
    service: &QueryViewService,
    engine: &FakeViewEngine,
    pending: PendingViewCreation,
) -> Result<PreparedViewCreation, CommandError> {
    let preparation = if engine.analyze_local_sql {
        declarations::resolve_local_definition(&pending)?
    } else {
        pending.capture_definition(
            novarocks_sql::compiler::SqlCompileControl::unbounded(),
            Default::default(),
        )?
    };
    service.analyze_create(engine, pending, preparation, None)
}

fn execute_view(
    service: &QueryViewService,
    engine: &FakeViewEngine,
    source: &str,
    command: ViewCommand<'_>,
    context: ViewRequestContext<'_>,
) -> Result<ViewStatementResult, CommandError> {
    match service.execute_command(engine, command, context)? {
        ViewStatementResult::PendingCreate(pending) => {
            let prepared = analyze_create(service, engine, *pending)?;
            service.publish_create(engine, prepared, source, context.connector_context.unwrap())?;
            Ok(ViewStatementResult::Ok)
        }
        other => Ok(other),
    }
}

fn connector_context() -> &'static ConnectorRequestContext {
    static CONTEXT: OnceLock<ConnectorRequestContext> = OnceLock::new();
    CONTEXT.get_or_init(|| {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(300),
            StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
    })
}

fn context<'a>(catalog: Option<&'a str>, database: &'a str) -> ViewRequestContext<'a> {
    ViewRequestContext {
        current_catalog: catalog,
        current_database: database,
        connector_context: Some(connector_context()),
    }
}

#[test]
fn admitted_trino_view_preserves_the_actual_definition_and_comment() {
    use novarocks_sql_parser::parser;

    let source =
        "CREATE VIEW IF NOT EXISTS ice.demo.v COMMENT 'visible' AS SELECT /* raw */  1 AS a";
    let TrinoStatement::CreateView(statement) = parser::parse_statement(source).unwrap() else {
        panic!("typed VIEW");
    };
    let engine = FakeViewEngine::default();
    let command = authorization::admitted_create(source, &statement).unwrap();
    let service = QueryViewService::new();
    assert!(matches!(
        execute_view(
            &service,
            &engine,
            source,
            command,
            context(Some("ice"), "base")
        )
        .unwrap(),
        ViewStatementResult::Ok
    ));
    let calls = engine.created.lock().unwrap();
    let [create] = calls.as_slice() else {
        panic!("one actual View command");
    };
    assert_eq!(create.definition.dialect, PersistedQueryDialect::Trino);
    assert_eq!(
        create.definition.raw_query_source,
        "SELECT /* raw */  1 AS a"
    );
    assert_eq!(create.definition.resolution.default_database, "base");
    assert_eq!(create.target.database, "demo");
    assert_eq!(create.comment.as_deref(), Some("visible"));
    assert!(create.if_not_exists && !create.or_replace);
}

trait ViewServiceTestExt {
    fn try_handle_statement(
        &self,
        engine: &FakeViewEngine,
        sql: &str,
        context: ViewRequestContext<'_>,
    ) -> Result<Option<ViewStatementResult>, String>;
}

impl ViewServiceTestExt for QueryViewService {
    fn try_handle_statement(
        &self,
        engine: &FakeViewEngine,
        sql: &str,
        context: ViewRequestContext<'_>,
    ) -> Result<Option<ViewStatementResult>, String> {
        let statement =
            crate::sql::parse_single_statement(sql).map_err(|error| error.to_string())?;
        let Some(command) = view_command(sql, &statement)? else {
            return Ok(None);
        };
        execute_view(self, engine, sql, command, context)
            .map(Some)
            .map_err(|error| error.to_string())
    }
}

fn view_command<'a>(
    source: &'a str,
    statement: &'a TrinoStatement,
) -> Result<Option<ViewCommand<'a>>, String> {
    let command = match statement {
        TrinoStatement::CreateView(node) => {
            authorization::admitted_create(source, node).map_err(|error| error.to_string())?
        }
        TrinoStatement::DropView(node) => ViewCommand::Drop { source, node },
        TrinoStatement::ShowCreate(node) if node.kind == ShowCreateKind::View => {
            ViewCommand::ShowCreate {
                source,
                name: &node.name,
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(command))
}

fn execute_refused_view_command(source: &str, error: CommandError) -> CommandError {
    let statement = crate::sql::parse_single_statement(source).unwrap();
    let command = view_command(source, &statement).unwrap().unwrap();
    let engine = FakeViewEngine {
        mutation_error: Some(error),
        ..Default::default()
    };
    execute_view(
        &QueryViewService::new(),
        &engine,
        source,
        command,
        context(Some("ice"), "db"),
    )
    .unwrap_err()
}

#[derive(Debug)]
struct ViewMutationRefusal(ConnectorMutationFailure);

impl std::fmt::Display for ViewMutationRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, formatter)
    }
}

impl std::error::Error for ViewMutationRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

impl novarocks_failure_types::FailureProjection for ViewMutationRefusal {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureProjection::failure_fact(&self.0)
    }
}

#[test]
fn external_view_mutations_author_kind_specific_sql_errors_at_the_statement() {
    use ConnectorMutationFailureKind::{AlreadyExists, InvalidRequest};
    use ConnectorObjectKind::{MaterializedView, Table, View};
    use novarocks_failure_types::SharedFailureCause;

    let materialized = MaterializedView {
        storage_table: ConnectorStorageTableIdentifier {
            namespace: vec!["db".into()].into(),
            name: "mv_storage".into(),
            catalog: None,
        },
    };
    for (sql, failure, kind, code, message) in [
        (
            "CREATE VIEW v AS SELECT 1",
            AlreadyExists,
            Table,
            "sql.admit.table_already_exists",
            "Table already exists: 'ice.db.v'",
        ),
        (
            "CREATE VIEW v AS SELECT 1",
            AlreadyExists,
            View,
            "sql.admit.table_already_exists",
            "View already exists: 'ice.db.v'",
        ),
        (
            "CREATE OR REPLACE VIEW v AS SELECT 1",
            AlreadyExists,
            materialized.clone(),
            "sql.admit.table_already_exists",
            "Materialized view already exists: 'ice.db.v'",
        ),
        (
            "DROP VIEW IF EXISTS v",
            InvalidRequest,
            materialized,
            "sql.admit.materialized_view_target",
            "View 'ice.db.v' does not exist, but a materialized view with that name exists. Did you mean DROP MATERIALIZED VIEW ice.db.v?",
        ),
    ] {
        let cause = SharedFailureCause::new(ViewMutationRefusal(
            ConnectorMutationFailure::new(failure, "the connector's original failure")
                .with_existing_object(kind),
        ));
        let disposition = Some(StatementExternalEffectDisposition::KnownUncommitted);
        let original = CommandError::from_failure_cause(cause.clone())
            .with_external_effect_disposition(disposition);
        let source = format!("-- comment before the statement\n  {sql}");
        let error = execute_refused_view_command(&source, original);
        let user = error.user_error().unwrap();
        assert_eq!(user.code().as_str(), code);
        assert_eq!(user.message(), message);
        let location = user.location().unwrap();
        assert_eq!((location.line(), location.column()), (2, 3));
        assert_eq!(error.failure_cause(), Some(&cause));
        assert_eq!(error.external_effect_disposition(), disposition);
    }
}

#[test]
fn external_view_refusals_without_a_confirmed_object_collision_remain_original() {
    use novarocks_failure_types::SharedFailureCause;

    for (failure, disposition) in [
        (
            ConnectorMutationFailure::new(
                ConnectorMutationFailureKind::CorruptData,
                "invalid storage-table",
            ),
            StatementExternalEffectDisposition::KnownUncommitted,
        ),
        (
            ConnectorMutationFailure::new(
                ConnectorMutationFailureKind::AlreadyExists,
                "outcome unresolved",
            )
            .with_existing_object(ConnectorObjectKind::View),
            StatementExternalEffectDisposition::CommitUnknown,
        ),
    ] {
        let original = CommandError::from_failure_cause(SharedFailureCause::new(failure))
            .with_external_effect_disposition(Some(disposition));
        assert_eq!(
            execute_refused_view_command("CREATE VIEW v AS SELECT 1", original.clone()),
            original
        );
    }
}

fn parse_query(sql: &str) -> Query {
    novarocks_sql_parser::parser::parse_query(sql).expect("parse typed query")
}

fn local_view_names(service: &QueryViewService, namespace: &str) -> Vec<String> {
    let snapshot = service.catalog_snapshot().unwrap();
    let mut names = snapshot
        .names_in_namespace("default_catalog", namespace)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    names.sort();
    names
}

#[test]
fn virtual_view_mutations_refuse_before_analysis_or_external_changes() {
    let service = QueryViewService::new();
    let engine = FakeViewEngine::default();
    engine.insert_view(
        ViewTarget {
            catalog: "system".into(),
            database: "metadata".into(),
            view: "v".into(),
        },
        "SELECT 1 AS a",
        "metadata",
    );
    for (catalog, database, name) in [
        (None, "db", "system.metadata.v"),
        (None, "db", "system.information_schema.v"),
        (None, "db", "warehouse.information_schema.v"),
        (None, "db", "information_schema.v"),
        (Some("system"), "metadata", "v"),
        (Some("warehouse"), "information_schema", "v"),
        (Some("warehouse"), "db", "information_schema.v"),
        (Some("DEFAULT_CATALOG"), "INFORMATION_SCHEMA", "v"),
    ] {
        for sql in [
            format!("CREATE VIEW {name} AS SELECT 1 AS a"),
            format!("CREATE VIEW IF NOT EXISTS {name} AS SELECT 1 AS a"),
            format!("DROP VIEW {name}"),
            format!("DROP VIEW IF EXISTS {name}"),
        ] {
            let statement = crate::sql::parse_single_statement(&sql).unwrap();
            let command = view_command(&sql, &statement)
                .unwrap()
                .expect("view command");
            let error = match service.execute_command(&engine, command, context(catalog, database))
            {
                Err(error) => error,
                Ok(_) => panic!("virtual view mutation succeeded: {sql}"),
            };
            assert_eq!(
                error.kind(),
                crate::api::CommandErrorKind::Unsupported,
                "{sql}"
            );
            assert_eq!(*engine.analyzed_count.lock().unwrap(), 0);
            assert!(engine.created.lock().unwrap().is_empty());
            assert_eq!(
                engine.views.lock().unwrap().len(),
                1,
                "read-only rejection precedes conditional DROP"
            );
        }
    }
    assert_eq!(
        service
            .catalog_snapshot()
            .unwrap()
            .names_in_namespace("default_catalog", "information_schema")
            .count(),
        0
    );
}

#[test]
fn session_view_ddl_preserves_registry_and_immutable_snapshot_behavior() {
    let service = QueryViewService::new();
    let engine = FakeViewEngine {
        analyze_local_sql: true,
        ..Default::default()
    };
    let ctx = context(None, "db");
    for sql in [
        "CREATE VIEW v2 AS SELECT 2 AS a",
        "CREATE VIEW v1 AS SELECT * FROM v2",
    ] {
        service.try_handle_statement(&engine, sql, ctx).unwrap();
    }
    assert_eq!(
        service
            .try_handle_statement(&engine, "CREATE VIEW v1 AS SELECT 1", ctx)
            .unwrap_err(),
        "view already exists: db.v1"
    );
    assert_eq!(local_view_names(&service, "db"), ["v1", "v2"]);
    declarations::analyze_snapshot_query(
        &service.catalog_snapshot().unwrap(),
        "SELECT x.a FROM v1 AS x",
        "db",
        &novarocks_sql::sql_mode::SqlSemanticSettings::default(),
    )
    .unwrap();
    service
        .try_handle_statement(&engine, "CREATE OR REPLACE VIEW v1 AS SELECT 3 AS a", ctx)
        .unwrap();
    let replaced = service.catalog_snapshot().unwrap();
    assert_eq!(
        replaced
            .get(&novarocks_catalog_types::naming::TableIdentity::new(
                "default_catalog",
                "db",
                "v1"
            ))
            .unwrap()
            .raw_sql
            .as_ref(),
        "SELECT 3 AS a"
    );
    service
        .try_handle_statement(&engine, "DROP VIEW v1", ctx)
        .unwrap();
    assert!(
        service
            .catalog_snapshot()
            .unwrap()
            .get(&novarocks_catalog_types::naming::TableIdentity::new(
                "default_catalog",
                "db",
                "v1"
            ))
            .is_none()
    );
}

#[test]
fn local_views_do_not_exist_on_a_new_service_instance() {
    let service = QueryViewService::new();
    let engine = FakeViewEngine {
        analyze_local_sql: true,
        ..Default::default()
    };
    service
        .try_handle_statement(
            &engine,
            "CREATE VIEW v AS SELECT 1 AS a",
            context(None, "db"),
        )
        .unwrap();
    let identity =
        novarocks_catalog_types::naming::TableIdentity::new("default_catalog", "db", "v");
    let original = service.catalog_snapshot().unwrap();
    assert!(original.get(&identity).is_some());
    drop(service);
    let restarted = QueryViewService::new();
    assert!(
        restarted
            .catalog_snapshot()
            .unwrap()
            .get(&identity)
            .is_none()
    );
    assert!(original.get(&identity).is_some());
    assert!(local_view_names(&restarted, "db").is_empty());
}

#[test]
fn trino_ignore_nulls_preserves_local_and_external_raw_source() {
    // This checks parsing and persisted source, not first_value execution capability.
    let body = "SELECT /* original */ first_value(a) IGNORE NULLS OVER () AS x FROM t";
    let parsed = novarocks_sql_parser::parser::parse_query(body).unwrap();
    let SetExpr::Select(select) = parsed.body.as_ref() else {
        panic!("select")
    };
    let novarocks_sql_parser::ast::SelectItem::SingleColumn(single_column) = &select.projection[0]
    else {
        panic!("original function call")
    };
    let Some(_) = &single_column.alias else {
        panic!("original function call")
    };
    let novarocks_sql_parser::ast::Expr::FunctionCall(call) = &single_column.expression else {
        panic!("original function call")
    };

    assert_eq!(
        call.null_treatment,
        Some(novarocks_sql_parser::ast::NullTreatment::IgnoreNulls)
    );
    assert!(call.window.is_some());
    let service = QueryViewService::new();
    let engine = FakeViewEngine::default();
    service
        .try_handle_statement(
            &engine,
            &format!("CREATE VIEW dialect_view AS {body}"),
            context(None, "db"),
        )
        .unwrap();
    let snapshot = service.catalog_snapshot().unwrap();
    assert_eq!(
        snapshot
            .get(&novarocks_catalog_types::naming::TableIdentity::new(
                "default_catalog",
                "db",
                "dialect_view"
            ))
            .unwrap()
            .raw_sql
            .as_ref(),
        body
    );
    let target = ViewTarget {
        catalog: "ice".into(),
        database: "db".into(),
        view: "external_dialect_view".into(),
    };
    engine.insert_view(target.clone(), body, "db");
    let external = engine
        .load_external_view(&target, connector_context())
        .unwrap()
        .unwrap();
    assert_eq!(external.definition.raw_query_source, body);
    assert_eq!(external.definition.dialect, PersistedQueryDialect::Trino);
    assert_eq!(
        novarocks_sql_parser::parser::parse_query(&external.definition.raw_query_source).unwrap(),
        parsed,
    );
}

#[test]
fn iceberg_ddl_routes_names_and_freezes_alias_and_table_shadow_rules() {
    let service = QueryViewService::new();
    let engine = FakeViewEngine {
        analyze_local_sql: true,
        ..Default::default()
    };
    let shadow = ViewTarget {
        catalog: "ice".to_string(),
        database: "db".to_string(),
        view: "shadow".to_string(),
    };
    engine.tables.lock().unwrap().insert(shadow);

    assert_eq!(
        service
            .try_handle_statement(
                &engine,
                "CREATE VIEW ice.db.shadow AS SELECT 1 AS a",
                context(None, "db"),
            )
            .unwrap_err(),
        "a table named ice.db.shadow already exists"
    );

    service
        .try_handle_statement(
            &engine,
            "CREATE VIEW db.v AS SELECT /* preserve */ 1 AS left_col,\n  2 AS right_col",
            context(Some("ice"), "ignored"),
        )
        .unwrap();
    let created = engine.created.lock().unwrap();
    assert_eq!(created[0].target.catalog, "ice");
    assert_eq!(created[0].target.database, "db");
    assert_eq!(
        created[0].definition.raw_query_source,
        "SELECT /* preserve */ 1 AS left_col,\n  2 AS right_col"
    );
    assert_eq!(
        created[0].definition.resolution.default_catalog, "ice",
        "external view must freeze its creation catalog"
    );
    assert_eq!(
        created[0]
            .columns
            .iter()
            .map(|column| column.name.as_ref())
            .collect::<Vec<_>>(),
        vec!["left_col", "right_col"]
    );
    drop(created);

    let analyzed_before = *engine.analyzed_count.lock().unwrap();
    assert!(
        service
            .try_handle_statement(
                &engine,
                "CREATE VIEW ice.db.bad (only_one) AS SELECT 1, 2",
                context(None, "db"),
            )
            .is_err()
    );
    assert_eq!(*engine.analyzed_count.lock().unwrap(), analyzed_before);
    assert!(
        engine
            .created
            .lock()
            .unwrap()
            .iter()
            .all(|request| request.target.view != "bad")
    );

    let analyzed_before = *engine.analyzed_count.lock().unwrap();
    service
        .try_handle_statement(
            &engine,
            "CREATE VIEW IF NOT EXISTS ice.db.v AS SELECT 9 AS a",
            context(None, "db"),
        )
        .unwrap();
    assert_eq!(*engine.analyzed_count.lock().unwrap(), analyzed_before);
}

#[test]
fn iceberg_show_create_escapes_comment_and_preserves_original_body() {
    let service = QueryViewService::new();
    let engine = FakeViewEngine::default();
    let target = ViewTarget {
        catalog: "ice".to_string(),
        database: "db".to_string(),
        view: "v".to_string(),
    };
    engine.views.lock().unwrap().insert(
        target,
        ResolvedExternalView {
            execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
            definition: PersistedQueryDefinition::new(
                "SELECT /* raw body */\n 1 AS a",
                PersistedQueryDialect::Trino,
                "ice",
                "db",
            )
            .unwrap(),
            comment: Some("say \"hello\"".to_string()),
            properties: HashMap::new(),
        },
    );
    let Some(ViewStatementResult::Definition { name, ddl }) = service
        .try_handle_statement(&engine, "SHOW   CREATE VIEW ice.db.v", context(None, "db"))
        .unwrap()
    else {
        panic!("expected SHOW CREATE VIEW definition");
    };
    assert_eq!(name, "v");
    assert_eq!(
        ddl,
        "CREATE VIEW ice.db.v COMMENT 'say \"hello\"' SECURITY INVOKER AS\nSELECT /* raw body */\n 1 AS a"
    );
    let (_, body) = ddl.split_once(" AS\n").unwrap();
    assert_eq!(body, "SELECT /* raw body */\n 1 AS a");
    novarocks_sql_parser::parser::parse_statement(&ddl).unwrap();
}

#[test]
fn dropping_external_database_does_not_remove_default_catalog_views() {
    let service = QueryViewService::new();
    let engine = FakeViewEngine::default();
    service
        .try_handle_statement(
            &engine,
            "CREATE VIEW v AS SELECT 1 AS a",
            context(None, "db"),
        )
        .unwrap();

    service.drop_database("ice", "db").unwrap();
    assert_eq!(local_view_names(&service, "db"), ["v"]);
    let original = service.catalog_snapshot().unwrap();
    service.drop_database("default_catalog", "db").unwrap();
    assert!(local_view_names(&service, "db").is_empty());
    assert_eq!(
        original
            .names_in_namespace("default_catalog", "db")
            .collect::<Vec<_>>(),
        ["v"]
    );
}

mod authorization;
mod declarations;

#[test]
fn show_create_reports_missing_local_and_external_views_as_user_errors() {
    let service = QueryViewService::new();
    let engine = FakeViewEngine::default();
    for catalog in ["default_catalog", "ice"] {
        let source = format!("SHOW CREATE VIEW {catalog}.db.missing");
        let statement = crate::sql::parse_single_statement(&source).unwrap();
        let command = view_command(&source, &statement).unwrap().unwrap();
        let err = execute_view(
            &service,
            &engine,
            &source,
            command,
            context(Some(catalog), "db"),
        )
        .expect_err("missing view");
        assert_eq!(
            err.user_error().unwrap().code().as_str(),
            "sql.analyze.unknown_table"
        );
    }
}
