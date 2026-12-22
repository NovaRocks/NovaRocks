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
use std::sync::{Arc, Mutex, RwLock};

use crate::persisted_query_definition::{PersistedQueryDefinition, PersistedQueryDialect};
use crate::view::{
    CreateViewCommand, ViewCommand, ViewEngine, ViewRequestContext, ViewService,
    ViewStatementResult,
};
use novarocks_catalog_types::naming::normalize_identifier;
use novarocks_sql_parser::ast::TrinoDropView;

pub(crate) const DEFAULT_CATALOG: &str = "default_catalog";

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct SessionViewKey {
    pub(crate) catalog: String,
    pub(crate) database: String,
    pub(crate) view: String,
}

#[derive(Clone, Debug)]
pub(crate) struct StoredView {
    pub(crate) declaration: Arc<novarocks_sql::planning::catalog::SqlViewDefinition>,
}

/// Immutable original local view facts. Holding a snapshot neither polls a
/// service nor grants a connector, scan, or resource capability.
#[derive(Clone, Debug)]
pub struct LocalViewSnapshot {
    entries: Arc<HashMap<SessionViewKey, StoredView>>,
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

    pub fn get(
        &self,
        identity: &novarocks_catalog_types::naming::TableIdentity,
    ) -> Option<&Arc<novarocks_sql::planning::catalog::SqlViewDefinition>> {
        self.entries
            .get(&SessionViewKey {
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
    registry: RwLock<Arc<HashMap<SessionViewKey, StoredView>>>,
    /// Serialises view DDL against other view DDL, so that a create and a drop
    /// of the same name keep statement order instead of interleaving their
    /// check-then-write halves.
    mutation: Mutex<()>,
}

impl QueryViewService {
    pub fn new() -> Self {
        Self {
            registry: RwLock::new(Arc::new(HashMap::new())),
            mutation: Mutex::new(()),
        }
    }
}

impl Default for QueryViewService {
    fn default() -> Self {
        Self::new()
    }
}

impl QueryViewService {
    fn create_session_view(
        &self,
        key: SessionViewKey,
        declaration: Arc<novarocks_sql::planning::catalog::SqlViewDefinition>,
        or_replace: bool,
    ) -> Result<(), String> {
        let _mutation = self
            .mutation
            .lock()
            .map_err(|error| format!("view mutation lock: {error}"))?;
        let mut registry = self
            .registry
            .write()
            .map_err(|error| format!("view registry write lock: {error}"))?;
        if registry.contains_key(&key) && !or_replace {
            return Err(format!(
                "view already exists: {}.{}",
                key.database, key.view
            ));
        }
        Arc::make_mut(&mut registry).insert(key, StoredView { declaration });
        Ok(())
    }

    fn drop_session_view(&self, key: &SessionViewKey) -> Result<(), String> {
        let _mutation = self
            .mutation
            .lock()
            .map_err(|error| format!("view mutation lock: {error}"))?;
        let mut registry = self
            .registry
            .write()
            .map_err(|error| format!("view registry write lock: {error}"))?;
        Arc::make_mut(&mut registry).remove(key);
        Ok(())
    }

    fn handle_create(
        &self,
        engine: &dyn ViewEngine,
        create_view: CreateViewCommand<'_>,
        context: ViewRequestContext<'_>,
    ) -> Result<ViewStatementResult, crate::api::CommandError> {
        let local_views = self.catalog_snapshot()?;
        let parts = view_object_name_parts(create_view.name);
        crate::view_iceberg::require_mutable_view_target(&parts, context)?;
        if let Some(target) =
            crate::view_iceberg::resolve_external_target_parts(engine, &parts, context)?
        {
            return crate::view_iceberg::create_external_view(
                engine,
                target,
                create_view,
                context,
                &local_views,
            );
        }
        let key = session_view_key(create_view.name, context.current_database)?;
        let definition = query_definition(create_view.raw_query, context)?;
        let target = crate::view::ViewTarget {
            catalog: key.catalog.clone(),
            database: key.database.clone(),
            view: key.view.clone(),
        };
        let identity = novarocks_catalog_types::naming::TableIdentity::new(
            &key.catalog,
            &key.database,
            &key.view,
        );
        if local_views.get(&identity).is_some() && !create_view.or_replace {
            return Err(format!("view already exists: {}.{}", key.database, key.view).into());
        }
        let connector_context = context.connector_context.ok_or_else(|| {
            "view definition analysis requires the admitted connector request context".to_string()
        })?;
        let (columns, reads) = engine.analyze_view_definition(
            crate::view::ViewDefinitionAnalysisRequest {
                catalog: &definition.resolution.default_catalog,
                database: &definition.resolution.default_database,
                target: &target,
                query: create_view.query,
                local_views: &local_views,
                statement_session: context.statement_session,
            },
            connector_context,
        )?;
        let declaration = Arc::new(novarocks_sql::planning::catalog::SqlViewDefinition {
            execution_mode: create_view.execution_mode,
            identity,
            origin: novarocks_sql::planning::catalog::SqlViewOrigin::Session,
            dialect: novarocks_sql::planning::catalog::SqlViewDialect::Trino,
            version: uuid::Uuid::now_v7().to_string().into(),
            raw_sql: definition.raw_query_source.as_str().into(),
            default_catalog: definition.resolution.default_catalog.as_str().into(),
            default_database: definition.resolution.default_database.as_str().into(),
            columns: columns.into(),
        });
        declaration.validate()?;
        Ok(ViewStatementResult::PreparedCreate(Box::new(
            crate::view::PreparedViewCreation {
                reads,
                publication: crate::view::ViewPublication::Session {
                    key,
                    declaration,
                    or_replace: create_view.or_replace,
                },
            },
        )))
    }

    fn handle_drop(
        &self,
        engine: &dyn ViewEngine,
        source: &str,
        node: &TrinoDropView,
        context: ViewRequestContext<'_>,
    ) -> Result<ViewStatementResult, crate::api::CommandError> {
        let parts = view_object_name_parts(&node.name);
        crate::view_iceberg::require_mutable_view_target(&parts, context)?;
        if let Some(target) =
            crate::view_iceberg::resolve_external_target_parts(engine, &parts, context)?
        {
            crate::view_iceberg::drop_external_view(engine, &target, source, node, context)?;
        } else {
            self.drop_session_view(&session_view_key(&node.name, context.current_database)?)?;
        }
        Ok(ViewStatementResult::Ok)
    }

    fn registry_snapshot(&self) -> Result<Arc<HashMap<SessionViewKey, StoredView>>, String> {
        self.registry
            .read()
            .map_err(|error| format!("view registry read lock: {error}"))
            .map(|registry| registry.clone())
    }
}

impl ViewService for QueryViewService {
    fn catalog_snapshot(&self) -> Result<LocalViewSnapshot, String> {
        Ok(LocalViewSnapshot {
            entries: self.registry_snapshot()?,
        })
    }

    fn execute_command(
        &self,
        engine: &dyn ViewEngine,
        command: ViewCommand<'_>,
        context: ViewRequestContext<'_>,
    ) -> Result<ViewStatementResult, crate::api::CommandError> {
        match command {
            ViewCommand::SetAuthorization { .. } => Err(crate::api::CommandError::new(
                crate::api::CommandErrorKind::Unsupported,
                "View transfer is not supported",
            )),
            ViewCommand::Create(create_view) => self.handle_create(engine, create_view, context),
            ViewCommand::Drop { source, node } => self.handle_drop(engine, source, node, context),
            ViewCommand::ShowCreate { name } => {
                crate::view_iceberg::show_create_view(engine, name, context)
            }
        }
    }

    fn publish_create(
        &self,
        engine: &dyn ViewEngine,
        prepared: crate::view::PreparedViewCreation,
        source: &str,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<(), crate::api::CommandError> {
        match prepared.publication {
            crate::view::ViewPublication::Session {
                key,
                declaration,
                or_replace,
            } => self
                .create_session_view(key, declaration, or_replace)
                .map_err(Into::into),
            crate::view::ViewPublication::External { request, span } => {
                crate::view_iceberg::publish_external_view(engine, request, source, span, context)
            }
        }
    }

    fn publish_transfer(
        &self,
        _engine: &dyn ViewEngine,
        _prepared: crate::view::PreparedViewTransfer,
        _source: &str,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<(), crate::api::CommandError> {
        Err(crate::api::CommandError::new(
            crate::api::CommandErrorKind::Unsupported,
            "View transfer is not supported",
        ))
    }

    fn drop_database(&self, catalog: &str, database: &str) -> Result<(), String> {
        if !catalog.eq_ignore_ascii_case(DEFAULT_CATALOG) {
            return Ok(());
        }
        let catalog = normalize_identifier(catalog)?;
        let database = normalize_identifier(database)?;
        let _mutation = self
            .mutation
            .lock()
            .map_err(|error| format!("view mutation lock: {error}"))?;
        let mut registry = self
            .registry
            .write()
            .map_err(|error| format!("view registry write lock: {error}"))?;
        Arc::make_mut(&mut registry)
            .retain(|key, _| key.catalog != catalog || key.database != database);
        Ok(())
    }
}

fn view_object_name_parts(name: &novarocks_sql_parser::ast::ObjectName) -> Vec<String> {
    name.parts.iter().map(|part| part.value.clone()).collect()
}

fn session_view_key(
    name: &novarocks_sql_parser::ast::ObjectName,
    current_database: &str,
) -> Result<SessionViewKey, String> {
    let parts = view_object_name_parts(name);
    let (catalog, database, view) = match parts.as_slice() {
        [view] => (
            DEFAULT_CATALOG.to_string(),
            current_database.to_string(),
            view.clone(),
        ),
        [database, view] => (DEFAULT_CATALOG.to_string(), database.clone(), view.clone()),
        [catalog, database, view] => (catalog.clone(), database.clone(), view.clone()),
        _ => return Err(format!("invalid view name: {}", parts.join("."))),
    };
    let catalog = normalize_identifier(&catalog)?;
    if catalog != DEFAULT_CATALOG {
        return Err(format!("unknown iceberg catalog: {catalog}"));
    }
    Ok(SessionViewKey {
        catalog,
        database: normalize_identifier(&database)?,
        view: normalize_identifier(&view)?,
    })
}

fn query_definition(
    raw_query_source: &str,
    context: ViewRequestContext<'_>,
) -> Result<PersistedQueryDefinition, String> {
    PersistedQueryDefinition::new(
        raw_query_source,
        PersistedQueryDialect::Trino,
        context.current_catalog.unwrap_or(DEFAULT_CATALOG),
        context.current_database,
    )
}
