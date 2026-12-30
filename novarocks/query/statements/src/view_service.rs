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

//! Query-application-owned view DDL, metadata, and declaration service.

use std::collections::HashMap;
use std::sync::{Arc, RwLock, RwLockWriteGuard};

use crate::api::{CommandError, CommandErrorKind};
use crate::persisted_query_definition::{PersistedQueryDefinition, PersistedQueryDialect};
use crate::view::errors::{already_exists, invoker_transfer, missing_view, view_conflict};
use crate::view::{
    CreateExternalViewRequest, CreateViewCommand, PendingViewCreation, PreparedViewCreation,
    PreparedViewTransfer, ViewColumnDefinition, ViewCommand, ViewEngine, ViewObject,
    ViewObservation, ViewPublication, ViewRequestContext, ViewService, ViewStatementResult,
    ViewTarget,
};
use crate::view_iceberg;
pub(crate) use novarocks_catalog_types::naming::DEFAULT_CATALOG;
use novarocks_catalog_types::naming::{
    TableIdentity, normalize_identifier, resolve_catalog_table_name,
};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{CreateOrReplacePolicy, ViewExecutionMode};
use novarocks_sql::analyze_error::AnalyzeError;
use novarocks_sql::compiler::SqlCapturedCatalogPreparation;
use novarocks_sql::planning::catalog::{SqlViewDefinition, SqlViewDialect, SqlViewOrigin};
use novarocks_sql::sql_mode::StatementSessionEnvironment;
use novarocks_sql_parser::{
    ast::{ObjectName, StatementPrincipalKind, TrinoSetAuthorization, ViewSecurity},
    build::{ident_from_catalog, object_name},
    printer::print_create_view_definition,
};

#[derive(Clone, Debug)]
struct StoredView {
    // Stable across replacements, unlike the declaration version.
    uuid: [u8; 16],
    declaration: Arc<SqlViewDefinition>,
    comment: Option<Arc<str>>,
}

type Registry = HashMap<ViewTarget, StoredView>;

/// Immutable original local view facts. Holding a snapshot neither polls a
/// service nor grants a connector, scan, or resource capability.
#[derive(Clone, Debug)]
pub struct LocalViewSnapshot {
    entries: Arc<Registry>,
}
impl LocalViewSnapshot {
    /// Names from this immutable statement snapshot; no live registry read.
    pub fn names_in_namespace<'a>(
        &'a self,
        catalog: &'a str,
        namespace: &'a str,
    ) -> impl Iterator<Item = &'a str> + 'a {
        self.entries
            .keys()
            .filter(move |key| key.catalog == catalog && key.database == namespace)
            .map(|key| key.view.as_str())
    }

    pub fn get(&self, identity: &TableIdentity) -> Option<&Arc<SqlViewDefinition>> {
        self.entries
            .get(&ViewTarget {
                catalog: identity.catalog.clone(),
                database: identity.namespace.clone(),
                view: identity.table.clone(),
            })
            .map(|view| &view.declaration)
    }
}

/// Local (non-external catalog) views, for as long as this query application
/// runs.
///
/// The in-process registry is the whole authority. Local views are the
/// process-runtime family: no external system defines them, so no external
/// system could rebuild them. Their lifetime ends with the hosting application
/// process rather than making a role adapter a durable metadata authority.
/// The family therefore owns no persistent key prefix, and a restart starts
/// from an empty registry.
///
/// `CREATE VIEW` and `DROP VIEW` use this process-local registry; catalog
/// enumeration reads an immutable snapshot of it. A deployment that
/// needs durable views defines them in an external catalog, whose connector owns
/// them as its own truth.
pub struct QueryViewService {
    registry: RwLock<Arc<Registry>>,
}

impl QueryViewService {
    pub fn new() -> Self {
        Self {
            registry: RwLock::new(Arc::new(HashMap::new())),
        }
    }
}

impl Default for QueryViewService {
    fn default() -> Self {
        Self::new()
    }
}

impl QueryViewService {
    fn write_registry(&self) -> Result<RwLockWriteGuard<'_, Arc<Registry>>, String> {
        self.registry
            .write()
            .map_err(|error| format!("view registry write lock: {error}"))
    }

    fn create_session_view(
        &self,
        target: ViewTarget,
        declaration: Arc<SqlViewDefinition>,
        comment: Option<String>,
        policy: CreateOrReplacePolicy,
        expected_uuid: Option<[u8; 16]>,
    ) -> Result<(), CommandError> {
        let mut registry = self.write_registry()?;
        // Another statement may have created the view while authorization was pending.
        let existing = registry.get(&target);
        if expected_uuid.is_some() && existing.map(|view| view.uuid) != expected_uuid {
            return Err(view_conflict(&target.qualified_name(), None));
        }
        let uuid = match existing {
            Some(current) => match policy {
                CreateOrReplacePolicy::NoOpIfExists => return Ok(()),
                CreateOrReplacePolicy::FailIfExists => return Err(view_exists(&target)),
                CreateOrReplacePolicy::ReplaceIfExists => current.uuid,
            },
            None => *uuid::Uuid::now_v7().as_bytes(),
        };
        Arc::make_mut(&mut registry).insert(
            target,
            StoredView {
                uuid,
                declaration,
                comment: comment.map(Into::into),
            },
        );
        Ok(())
    }

    fn handle_create(
        &self,
        engine: &dyn ViewEngine,
        create: CreateViewCommand<'_>,
        context: ViewRequestContext<'_>,
    ) -> Result<ViewStatementResult, CommandError> {
        let target = mutable_target(create.name, context)?;
        let local_views = self.catalog_snapshot()?;
        let local = target.catalog == DEFAULT_CATALOG;
        if local && !create.or_replace && local_views.entries.contains_key(&target) {
            return if create.if_not_exists {
                Ok(ViewStatementResult::Ok)
            } else {
                Err(view_exists(&target))
            };
        }
        if !local && create.if_not_exists {
            let connector_context = context
                .connector_context
                .ok_or_else(|| "view observation requires connector request context".to_string())?;
            if let Some(kind) =
                engine.observe_view(&target, ViewObservation::CreateIfAbsent, connector_context)?
            {
                let label = match kind {
                    ViewObject::View { .. } => return Ok(ViewStatementResult::Ok),
                    ViewObject::Table => "Table",
                    ViewObject::MaterializedView => "Materialized view",
                };
                return Err(CommandError::from_user_error(already_exists(
                    &target.qualified_name(),
                    label,
                    create.source,
                    create.span,
                )));
            }
        }
        let definition = PersistedQueryDefinition::new(
            create.raw_query,
            PersistedQueryDialect::Trino,
            context.current_catalog.unwrap_or(DEFAULT_CATALOG),
            context.current_database,
        )?;
        Ok(ViewStatementResult::PendingCreate(Box::new(
            PendingViewCreation {
                execution_mode: create.execution_mode,
                target,
                definition,
                query: create.query.clone(),
                local_views,
                comment: create.comment.map(str::to_owned),
                span: create.span,
                or_replace: create.or_replace,
                if_not_exists: create.if_not_exists,
            },
        )))
    }

    fn prepare_publication(
        &self,
        create: PendingViewCreation,
        columns: Vec<ViewColumnDefinition>,
    ) -> Result<ViewPublication, CommandError> {
        let PendingViewCreation {
            execution_mode,
            target,
            definition,
            query: _,
            local_views,
            comment,
            span,
            or_replace,
            if_not_exists,
        } = create;
        if target.catalog == DEFAULT_CATALOG {
            let declaration = Arc::new(SqlViewDefinition {
                materialized: false,
                execution_mode,
                identity: TableIdentity::new(&target.catalog, &target.database, &target.view),
                origin: SqlViewOrigin::Session,
                dialect: SqlViewDialect::Trino,
                version: uuid::Uuid::now_v7().to_string().into(),
                raw_sql: definition.raw_query_source.as_str().into(),
                default_catalog: definition.resolution.default_catalog.as_str().into(),
                default_database: definition.resolution.default_database.as_str().into(),
                columns: columns.into(),
            });
            declaration.validate()?;
            Ok(ViewPublication::Session {
                expected_uuid: local_views.entries.get(&target).map(|view| view.uuid),
                target,
                declaration,
                comment,
                policy: if or_replace {
                    CreateOrReplacePolicy::ReplaceIfExists
                } else if if_not_exists {
                    CreateOrReplacePolicy::NoOpIfExists
                } else {
                    CreateOrReplacePolicy::FailIfExists
                },
            })
        } else {
            Ok(ViewPublication::External {
                span,
                request: CreateExternalViewRequest {
                    execution_mode,
                    target,
                    columns,
                    definition,
                    comment,
                    or_replace,
                    if_not_exists,
                    properties: Vec::new(),
                },
            })
        }
    }

    fn prepare_transfer(
        &self,
        engine: &dyn ViewEngine,
        source: &str,
        node: &TrinoSetAuthorization,
        context: ViewRequestContext<'_>,
    ) -> Result<ViewStatementResult, CommandError> {
        let target = resolve_target(&node.source, context)?;
        let missing = || {
            CommandError::from_user_error(missing_view(&target.qualified_name(), source, node.span))
        };
        if novarocks_sql::system_table::is_system_table_name(&target.catalog, &target.database) {
            return Err(missing());
        }
        let expected_uuid = if target.catalog == DEFAULT_CATALOG {
            self.catalog_snapshot()?
                .entries
                .get(&target)
                .ok_or_else(missing)?
                .uuid
        } else {
            let context = context
                .connector_context
                .ok_or_else(|| "view observation requires connector request context".to_string())?;
            match engine.observe_view(&target, ViewObservation::Transfer, context)? {
                Some(ViewObject::View { uuid }) => uuid
                    .ok_or_else(|| "view transfer observation did not return a UUID".to_string())?,
                _ => return Err(missing()),
            }
        };
        let principal = &node.principal;
        if principal.kind == StatementPrincipalKind::Role {
            return Err(CommandError::from_user_error(
                AnalyzeError::unsupported_query_shape(
                    "View authorization cannot be set to a role",
                    principal.name.span,
                )
                .to_user_error(Some(source)),
            ));
        }
        if principal.name.value.trim().is_empty() {
            return Err(CommandError::from_user_error(
                AnalyzeError::invalid_argument("View owner must not be blank", principal.name.span)
                    .to_user_error(Some(source)),
            ));
        }
        Ok(ViewStatementResult::PreparedTransfer(Box::new(
            PreparedViewTransfer {
                target,
                owner: principal.name.value.clone(),
                span: node.span,
                expected_uuid,
            },
        )))
    }

    fn transfer_session_view(
        &self,
        prepared: PreparedViewTransfer,
        source: &str,
    ) -> Result<(), CommandError> {
        let mut registry = self.write_registry()?;
        let target = prepared.target;
        let current = registry.get(&target).ok_or_else(|| {
            CommandError::from_user_error(missing_view(
                &target.qualified_name(),
                source,
                prepared.span,
            ))
        })?;
        if current.uuid != prepared.expected_uuid {
            return Err(view_conflict(&target.qualified_name(), None));
        }
        let ViewExecutionMode::Definer { owner } = &current.declaration.execution_mode else {
            return Err(CommandError::from_user_error(invoker_transfer(
                source,
                prepared.span,
            )));
        };
        if owner.as_ref() == prepared.owner {
            return Ok(());
        }
        let mut updated = current.clone();
        Arc::make_mut(&mut updated.declaration).execution_mode = ViewExecutionMode::Definer {
            owner: prepared.owner.into(),
        };
        Arc::make_mut(&mut registry).insert(target, updated);
        Ok(())
    }

    fn show_create(
        &self,
        engine: &dyn ViewEngine,
        source: &str,
        name: &ObjectName,
        context: ViewRequestContext<'_>,
    ) -> Result<ViewStatementResult, CommandError> {
        let target = resolve_target(name, context)?;
        let missing = || {
            CommandError::from_user_error(missing_view(&target.qualified_name(), source, name.span))
        };
        if target.catalog == DEFAULT_CATALOG {
            let snapshot = self.catalog_snapshot()?;
            let view = snapshot.entries.get(&target).ok_or_else(missing)?;
            render_definition(
                target,
                &view.declaration.execution_mode,
                view.comment.as_deref(),
                &view.declaration.raw_sql,
            )
        } else {
            let context = context
                .connector_context
                .ok_or_else(|| "SHOW CREATE VIEW requires connector request context".to_string())?;
            let view = engine
                .load_external_view(&target, context)?
                .ok_or_else(missing)?;
            render_definition(
                target,
                &view.execution_mode,
                view.comment.as_deref(),
                &view.definition.raw_query_source,
            )
        }
    }
}

impl ViewService for QueryViewService {
    fn catalog_snapshot(&self) -> Result<LocalViewSnapshot, String> {
        let registry = self
            .registry
            .read()
            .map_err(|error| format!("view registry read lock: {error}"))?;
        Ok(LocalViewSnapshot {
            entries: registry.clone(),
        })
    }

    fn execute_command(
        &self,
        engine: &dyn ViewEngine,
        command: ViewCommand<'_>,
        context: ViewRequestContext<'_>,
    ) -> Result<ViewStatementResult, CommandError> {
        match command {
            ViewCommand::SetAuthorization { source, node } => {
                self.prepare_transfer(engine, source, node, context)
            }
            ViewCommand::Create(create) => self.handle_create(engine, create, context),
            ViewCommand::Drop { source, node } => {
                let target = mutable_target(&node.name, context)?;
                if target.catalog == DEFAULT_CATALOG {
                    let mut registry = self.write_registry()?;
                    Arc::make_mut(&mut registry).remove(&target);
                } else {
                    view_iceberg::drop_external_view(engine, &target, source, node, context)?;
                }
                Ok(ViewStatementResult::Ok)
            }
            ViewCommand::ShowCreate { source, name } => {
                self.show_create(engine, source, name, context)
            }
        }
    }

    fn analyze_create(
        &self,
        engine: &dyn ViewEngine,
        pending: PendingViewCreation,
        preparation: SqlCapturedCatalogPreparation,
        statement_session: Option<&StatementSessionEnvironment>,
    ) -> Result<PreparedViewCreation, CommandError> {
        let (columns, reads, references) =
            engine.analyze_view_definition(preparation, statement_session)?;
        let publication = self.prepare_publication(pending, columns)?;
        Ok(PreparedViewCreation {
            reads,
            references,
            publication,
        })
    }

    fn publish_create(
        &self,
        engine: &dyn ViewEngine,
        prepared: PreparedViewCreation,
        source: &str,
        context: &ConnectorRequestContext,
    ) -> Result<(), CommandError> {
        match prepared.publication {
            ViewPublication::Session {
                target,
                declaration,
                comment,
                policy,
                expected_uuid,
            } => self.create_session_view(target, declaration, comment, policy, expected_uuid),
            ViewPublication::External { request, span } => {
                view_iceberg::publish_external_view(engine, request, source, span, context)
            }
        }
    }

    fn publish_transfer(
        &self,
        engine: &dyn ViewEngine,
        prepared: PreparedViewTransfer,
        source: &str,
        context: &ConnectorRequestContext,
    ) -> Result<(), CommandError> {
        if prepared.target.catalog == DEFAULT_CATALOG {
            self.transfer_session_view(prepared, source)
        } else {
            view_iceberg::publish_transfer(engine, prepared, source, context)
        }
    }

    fn drop_database(&self, catalog: &str, database: &str) -> Result<(), String> {
        if !catalog.eq_ignore_ascii_case(DEFAULT_CATALOG) {
            return Ok(());
        }
        let catalog = normalize_identifier(catalog)?;
        let database = normalize_identifier(database)?;
        let mut registry = self.write_registry()?;
        Arc::make_mut(&mut registry)
            .retain(|key, _| key.catalog != catalog || key.database != database);
        Ok(())
    }
}

fn view_exists(target: &ViewTarget) -> CommandError {
    format!("view already exists: {}.{}", target.database, target.view).into()
}

fn resolve_target(
    name: &ObjectName,
    context: ViewRequestContext<'_>,
) -> Result<ViewTarget, String> {
    let parts = name
        .parts
        .iter()
        .map(|part| part.value.clone())
        .collect::<Vec<_>>();
    let target = resolve_catalog_table_name(
        &parts,
        Some(context.current_catalog.unwrap_or(DEFAULT_CATALOG)),
        context.current_database,
    )?;
    Ok(ViewTarget {
        catalog: target.catalog,
        database: target.namespace,
        view: target.table,
    })
}

fn mutable_target(
    name: &ObjectName,
    context: ViewRequestContext<'_>,
) -> Result<ViewTarget, CommandError> {
    let target = resolve_target(name, context)?;
    if novarocks_sql::system_table::is_system_table_name(&target.catalog, &target.database) {
        return Err(CommandError::new(
            CommandErrorKind::Unsupported,
            "system catalogs and information_schema are read-only",
        ));
    }
    Ok(target)
}

fn render_definition(
    target: ViewTarget,
    mode: &ViewExecutionMode,
    comment: Option<&str>,
    sql: &str,
) -> Result<ViewStatementResult, CommandError> {
    let name = object_name(
        [&target.catalog, &target.database, &target.view]
            .into_iter()
            .map(|part| ident_from_catalog(part.as_str()))
            .collect(),
    )
    .map_err(|error| error.to_string())?;
    let security = match mode {
        ViewExecutionMode::Invoker => ViewSecurity::Invoker,
        ViewExecutionMode::Definer { .. } => ViewSecurity::Definer,
    };
    let ddl = print_create_view_definition(&name, comment, security, sql)
        .map_err(|error| error.to_string())?;
    Ok(ViewStatementResult::Definition {
        name: target.view,
        ddl,
    })
}
