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

//! Original-statement description of a table_changes call.

use super::*;
use novarocks_access_control::{CatalogAction, StatementAccess};
use novarocks_sql::compiler::AccessRecord;

#[cfg(test)]
mod tests;
use crate::connector::schema_creation;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadOriginalTableObservation, ConnectorReadRelationPreparationKind,
    ConnectorReadRelationPreparationRequest, SchemaTableName,
};
use novarocks_connector_api::connector::{ConnectorTableRequest, ConnectorTableResolution};
use novarocks_connector_types::ConnectorReadChangeWindow;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorReadSelector, ConnectorTableIdentity,
};
use novarocks_failure_types::SharedFailureCause;
use novarocks_query::preparation::TableChangesFactPort;
use novarocks_query::preparation::bindings::{
    QueryScanMaterialization, QueryTableBinding, QueryTableBindingAdmission, QueryTableBindingKey,
};
use novarocks_sql::column_value_type::ColumnValueType;
use novarocks_sql::compiler::{TableChangesFact, TableChangesNeed, TableChangesSelectors};

pub(super) struct CoordinatorTableChangesFacts<V: CatalogViews> {
    pub(super) owners: CompletionFactOwners<V>,
    pub(super) scope: StatementFactScope<V>,
    pub(super) session: ConnectorSession,
}

fn connector_failure(error: ConnectorError) -> SqlCompileError {
    SqlCompileError::CompilationSource(SharedFailureCause::new(error))
}

#[async_trait]
impl<V: CatalogViews> TableChangesFactPort for CoordinatorTableChangesFacts<V> {
    async fn resolve_table_changes(
        &self,
        needs: &[TableChangesNeed],
    ) -> Result<Vec<TableChangesFact>, SqlCompileError> {
        let cpu = self
            .scope
            .planning
            .as_ref()
            .and_then(|input| input.cpu.as_ref())
            .ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "table_changes requires the original planning CPU".into(),
                )
            })?;
        let mut facts = Vec::with_capacity(needs.len());
        let access = statement_access(&self.owners, &self.scope)?;
        for need in needs {
            if need.is_query() {
                facts.push(self.describe_query(cpu, need, &access).await?);
                continue;
            }
            let fact = authorize_description(
                need.requires_early_authorization(),
                self.scope.access.connector_context().stop(),
                &access,
                need.catalog_binding().catalog_name.as_str(),
                need.span(),
                async {
                    let fact = self.describe_call(cpu, need).await?;
                    let relation = fact.relation_access();
                    Ok((fact, relation))
                },
            )
            .await?;
            facts.push(fact);
        }
        Ok(facts)
    }
}

/// The caller has resolved the registered function. Do not poll the argument
/// and observation future until execution is allowed, even for a cached call.
async fn authorize_description<T>(
    early: bool,
    stop: &novarocks_resource_api::stop::StopToken,
    access: &StatementAccess,
    catalog: &str,
    span: novarocks_sql_parser::Span,
    describe: impl Future<Output = Result<(T, AccessRecord), SqlCompileError>>,
) -> Result<T, SqlCompileError> {
    // Stored calls produce ordered access records during analysis. The caller
    // must not be checked here for work performed under a view owner.
    if !early {
        return describe.await.map(|(fact, _)| fact);
    }
    wait_for_access(
        stop,
        span,
        access.check_catalog(
            catalog,
            CatalogAction::ExecuteFunction {
                schema: "system".into(),
                function: "table_changes".into(),
            },
        ),
    )
    .await?;
    let (fact, read) = describe.await?;
    check_access_record(stop, access, &read).await?;
    Ok(fact)
}

impl<V: CatalogViews> CoordinatorTableChangesFacts<V> {
    async fn describe_query(
        &self,
        cpu: &CoordinatorPlanningCpuSource,
        need: &TableChangesNeed,
        access: &StatementAccess,
    ) -> Result<TableChangesFact, SqlCompileError> {
        use novarocks_connector_api::connector::ConnectorSystemRoutine;
        let bindings = self.scope.access.bindings();
        let catalogs = self
            .owners
            .catalog_application
            .as_deref()
            .ok_or_else(|| need.not_registered())?;
        let pin = bindings
            .acquire_table_changes_pin(
                need.catalog_binding(),
                catalogs,
                self.owners.connector_control.as_ref(),
            )
            .map_err(CatalogResolutionError::into_compile)?;
        let control = pin.binding().metadata().clone();
        if !control
            .system_routines()
            .contains(&ConnectorSystemRoutine::Query)
        {
            return Err(need.not_registered());
        }
        let subject = need.invocation().subject();
        let context = novarocks_query::preparation::bindings::for_subject(
            self.scope.access.connector_context(),
            subject,
        );
        check_access_record(context.stop(), access, &need.query_access()).await?;
        let mut calls = bindings.table_queries.lock().await;
        let catalog = &need.catalog_binding().catalog_name;
        let key = |index| QueryTableBindingKey::query_function(catalog.as_str(), index);
        if let Some(index) = calls.iter().position(|old| old == need.invocation()) {
            let id = bindings
                .resolved_for(&key(index), subject)
                .transpose()
                .map_err(CatalogResolutionError::into_compile)?
                .ok_or_else(|| {
                    SqlCompileError::Compilation("Missing original table query binding".into())
                })?;
            let known = bindings.binding(id).map_err(SqlCompileError::Compilation)?;
            return TableChangesFact::query(
                need,
                id,
                novarocks_sql::planning::catalog::catalog_table(&known.resolved).columns,
                known
                    .source_metadata
                    .as_ref()
                    .and_then(|m| m.planning_facts.row_count_column().cloned()),
            );
        }
        bindings
            .require_catalog_observation_allowed()
            .map_err(SqlCompileError::Compilation)?;
        let sql = cpu
            .table_query_text(
                self.owners.required_constants.clone(),
                self.scope.access.capacity().try_clone().map_err(
                    novarocks_query::preparation::required_constant_eval::work_error_to_compile,
                )?,
                need.clone(),
            )
            .await
            .map_err(|h| {
                SqlCompileError::Compilation(format!("Table query argument CPU failed: {h:?}"))
            })??;
        let table = ConnectorTableIdentity {
            catalog_name: catalog.clone(),
            namespace: "system".into(),
            table: "query".into(),
        };
        let prepared = control
            .prepare_table_query(
                ConnectorTableRequest {
                    table: table.clone(),
                    resolution: ConnectorTableResolution::StrictBaseTable,
                    context: context.clone(),
                },
                sql,
            )
            .await
            .map_err(connector_failure)?;
        let (original, columns) = cpu
            .evaluate_with(
                move || {
                    let original = schema_creation::with_schema_creation(&context, |creation| {
                        control.create_prepared_table(prepared, creation)
                    })
                    .map_err(schema_creation::connector_schema_error)
                    .map_err(connector_failure)?;
                    if original.identity != table {
                        return Err(SqlCompileError::Compilation(
                            "Table query changed identity".into(),
                        ));
                    }
                    let columns = original
                        .schema()
                        .fields()
                        .iter()
                        .zip(original.execution_schema().bindings())
                        .map(|(field, ty)| {
                            ColumnDef::from_value_type(field.name().clone(), ty.clone(), None)
                                .map_err(|e| SqlCompileError::Compilation(e.to_string()))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok((original, columns))
                },
                SqlCompileError::CompilationSource,
            )
            .await
            .map_err(|h| {
                SqlCompileError::Compilation(format!("Table query description CPU failed: {h:?}"))
            })??;
        bindings
            .verify_table_changes_pin(need.catalog_binding(), catalogs, &pin)
            .map_err(CatalogResolutionError::into_compile)?;
        let row_count = original.planning_facts.row_count_column().cloned();
        let id = bindings
            .insert_for(key(calls.len()), subject, |id| {
                let fact = TableChangesFact::query(need, id, columns.clone(), row_count.clone())
                    .map_err(|e| e.to_string())?;
                Ok(ChangeSource { original, pin }.binding(&fact))
            })
            .map_err(SqlCompileError::Compilation)?;
        calls.push(need.invocation().clone());
        TableChangesFact::query(need, id, columns, row_count)
    }

    async fn describe_call(
        &self,
        cpu: &CoordinatorPlanningCpuSource,
        need: &TableChangesNeed,
    ) -> Result<TableChangesFact, SqlCompileError> {
        let mut calls = self
            .scope
            .access
            .bindings()
            .table_changes_calls
            .lock()
            .await;
        if let Some((_, selectors)) = calls
            .iter()
            .find(|(original, _)| original == need.invocation())
        {
            return self.describe(cpu, need, selectors).await;
        }
        self.scope
            .access
            .bindings()
            .require_catalog_observation_allowed()
            .map_err(SqlCompileError::Compilation)?;
        let selectors = cpu
            .table_changes_arguments(
                Arc::clone(&self.owners.required_constants),
                self.scope.access.capacity().try_clone().map_err(
                    novarocks_query::preparation::required_constant_eval::work_error_to_compile,
                )?,
                need.clone(),
            )
            .await
            .map_err(|health| {
                SqlCompileError::Compilation(format!(
                    "table_changes argument CPU failed: {health:?}"
                ))
            })??;
        let fact = self.describe(cpu, need, &selectors).await?;
        calls.push((need.invocation().clone(), selectors));
        Ok(fact)
    }

    async fn describe(
        &self,
        cpu: &CoordinatorPlanningCpuSource,
        need: &TableChangesNeed,
        selectors: &TableChangesSelectors,
    ) -> Result<TableChangesFact, SqlCompileError> {
        let bindings = self.scope.access.bindings();
        let ready = prepare_change_read(
            bindings,
            need,
            selectors,
            self.scope.access.connector_context(),
            &self.session,
            self.owners.catalog_application.as_deref(),
            self.owners.connector_control.as_ref(),
        )
        .await?;
        let (input, source) = match ready {
            PreparedChangeRead::Known(fact) => return Ok(*fact),
            PreparedChangeRead::Source(source) => *source,
        };
        let columns = cpu
            .evaluate_with(move || input.describe(), SqlCompileError::CompilationSource)
            .await
            .map_err(|health| {
                SqlCompileError::Compilation(format!(
                    "table_changes description CPU failed: {health:?}"
                ))
            })??;
        source.install(bindings, need, selectors, columns)
    }
}

/// The connector supplies its original observation. Column creation and
/// installation remain on the CPU turn owned by the requesting statement.
pub enum PreparedChangeRead {
    Known(Box<TableChangesFact>),
    Source(Box<(TableChangesDescriptionInput, ChangeSource)>),
}

pub struct ChangeSource {
    original: novarocks_connector_api::connector::ConnectorTableMetadata,
    pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
}

pub async fn prepare_change_read<M: Default>(
    bindings: &novarocks_query::preparation::bindings::BindingScope<
        crate::query_bindings::StatementCatalog,
        M,
    >,
    need: &TableChangesNeed,
    selectors: &TableChangesSelectors,
    context: &ConnectorRequestContext,
    session: &ConnectorSession,
    catalogs: Option<&dyn crate::CatalogApplicationPort>,
    controls: &crate::ConnectorControlHost,
) -> Result<PreparedChangeRead, SqlCompileError> {
    let subject = need.invocation().subject();
    let context = &novarocks_query::preparation::bindings::for_subject(context, subject);
    let key = QueryTableBindingKey::table_changes(selectors, need);
    if let Some(id) = bindings
        .resolved_for(&key, subject)
        .transpose()
        .map_err(CatalogResolutionError::into_compile)?
    {
        let known = bindings.binding(id).map_err(SqlCompileError::Compilation)?;
        let table = novarocks_sql::planning::catalog::catalog_table(&known.resolved);
        return Ok(PreparedChangeRead::Known(Box::new(TableChangesFact::new(
            need,
            selectors,
            id,
            table.columns,
        )?)));
    }
    bindings
        .require_catalog_observation_allowed()
        .map_err(SqlCompileError::Compilation)?;

    let name = &selectors.relation;
    let window =
        ConnectorReadChangeWindow::new(selectors.start_snapshot_id, selectors.end_snapshot_id);
    let (original, pin) = {
        let mut sources = bindings.table_changes_sources.lock().await;
        let inputs = sources.entry(name.clone()).or_default();
        let (authorized, pin) = if let Some(pair) = inputs.readers.get(subject) {
            pair.clone()
        } else {
            let catalogs = catalogs.ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "table_changes has no original catalog application".into(),
                )
            })?;
            let pin = bindings
                .acquire_table_changes_pin(need.catalog_binding(), catalogs, controls)
                .map_err(CatalogResolutionError::into_compile)?;
            let identity = ConnectorTableIdentity {
                catalog_name: need.catalog_binding().catalog_name.clone(),
                namespace: Arc::from(name.namespace.as_str()),
                table: Arc::from(name.table.as_str()),
            };
            let control = pin.binding().metadata();
            let original = schema_creation::load_coordinator_source_table_async(
                control.as_ref(),
                ConnectorTableRequest {
                    table: identity.clone(),
                    resolution: ConnectorTableResolution::StrictBaseTable,
                    context: context.clone(),
                },
            )
            .await
            .map_err(connector_failure)?;
            if original.identity != identity {
                return Err(connector_failure(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "table_changes original table observation returned another relation",
                )));
            }
            bindings
                .verify_table_changes_pin(need.catalog_binding(), catalogs, &pin)
                .map_err(CatalogResolutionError::into_compile)?;
            inputs
                .readers
                .insert(subject.clone(), (original.clone(), pin.clone()));
            (original, pin)
        };
        let (first_reader, first) = inputs
            .first
            .get_or_insert_with(|| (subject.clone(), authorized.clone()));
        let original = if first_reader == subject {
            authorized
        } else {
            schema_creation::with_schema_creation(context, |creation| {
                pin.binding().metadata().bind_observed_input(
                    first,
                    &authorized,
                    Some(window),
                    context,
                    creation,
                )
            })
            .map_err(schema_creation::connector_schema_error)
            .map_err(connector_failure)?
        };
        (original, pin)
    };
    let read = controls
        .read_for_planning_pin(&pin)
        .map_err(connector_failure)?;
    let read = novarocks_query::connector_read_facts::request_control_for(&read, context).map_err(
        |error| {
            error.into_original_cause().map_or_else(
                |error| SqlCompileError::Compilation(error.to_string()),
                SqlCompileError::CompilationSource,
            )
        },
    )?;
    let metadata = read.metadata();
    let source = original.source_read_facts().cloned().ok_or_else(|| {
        SqlCompileError::Compilation(
            "table_changes table observation has no original source facts".into(),
        )
    })?;
    let request = ConnectorReadRelationPreparationRequest::new(
        SchemaTableName::try_new(&name.namespace, &name.table).map_err(connector_failure)?,
        ConnectorReadRelationPreparationKind::TableChanges { window },
    )
    .with_original_table(ConnectorReadOriginalTableObservation {
        table: original.table.clone(),
        source,
    });
    let missing = || {
        SqlCompileError::Compilation(
            "table_changes cannot recover its original table observation".into(),
        )
    };
    let session = context.statement_session().unwrap_or(session);
    let preparation = metadata
        .prepare_relation(session, &request)
        .await
        .map_err(connector_failure)?
        .ok_or_else(missing)?;
    let description = TableChangesDescriptionInput {
        metadata,
        preparation,
        session: session.clone(),
        context: context.clone(),
    };
    Ok(PreparedChangeRead::Source(Box::new((
        description,
        ChangeSource { original, pin },
    ))))
}

impl ChangeSource {
    fn binding(self, fact: &TableChangesFact) -> QueryTableBinding {
        let Self { original, pin } = self;
        QueryTableBinding {
            resolved: fact.resolved().clone(),
            statistics_pin: None,
            admission: QueryTableBindingAdmission::Exact(pin.clone()),
            source_metadata: Some(original.clone()),
            scan_materialization: Some(QueryScanMaterialization {
                table: original.table.clone(),
                selector: ConnectorReadSelector::Current,
                mv_partition_selection: None,
                planning_pin: pin.clone(),
            }),
            mv_target_read: None,
            write_target_admission: None,
            frozen_cohort_read: None,
            frozen_snapshot_materializations: Default::default(),
            prepared_source_reads: Default::default(),
        }
    }
    pub fn install<M: Default>(
        self,
        bindings: &novarocks_query::preparation::bindings::BindingScope<
            crate::query_bindings::StatementCatalog,
            M,
        >,
        need: &TableChangesNeed,
        selectors: &TableChangesSelectors,
        columns: Vec<ColumnDef>,
    ) -> Result<TableChangesFact, SqlCompileError> {
        let key = QueryTableBindingKey::table_changes(selectors, need);
        let id = bindings
            .insert_for(key, need.invocation().subject(), |id| {
                let fact = TableChangesFact::new(need, selectors, id, columns.clone())
                    .map_err(|error| error.to_string())?;
                Ok(self.binding(&fact))
            })
            .map_err(SqlCompileError::Compilation)?;
        TableChangesFact::new(need, selectors, id, columns)
    }
}

pub struct TableChangesDescriptionInput {
    metadata: Arc<dyn novarocks_connector_api::connector::read_stack::ConnectorReadMetadata>,
    preparation: novarocks_connector_api::connector::read_stack::ConnectorReadRelationPreparation,
    session: ConnectorSession,
    context: ConnectorRequestContext,
}

impl TableChangesDescriptionInput {
    pub fn describe(self) -> Result<Vec<ColumnDef>, SqlCompileError> {
        let Self {
            metadata,
            preparation,
            session,
            context,
        } = self;
        let (handle, _) = metadata
            .create_prepared_relation(preparation)
            .map_err(connector_failure)?
            .ok_or_else(|| {
                SqlCompileError::Compilation(
                    "table_changes cannot recover its original table observation".into(),
                )
            })?
            .into_parts();
        let columns = metadata
            .get_column_bindings(&session, &handle)
            .map_err(connector_failure)?;
        let columns = columns
            .iter()
            .filter(|column| !column.is_hidden())
            .map(|column| column.column().clone())
            .collect::<Vec<_>>();
        let public = schema_creation::with_schema_creation(&context, |creation| {
            metadata.read_public_schema(&session, &handle, &columns, creation)
        })
        .map_err(schema_creation::connector_schema_error)
        .map_err(connector_failure)?;
        let execution = public.execution_schema().ok_or_else(|| {
            SqlCompileError::Compilation(
                "table_changes description lacks exact execution types".into(),
            )
        })?;
        if execution.bindings().len() != columns.len()
            || public.schema().fields().len() != columns.len()
        {
            return Err(SqlCompileError::Compilation(
                "table_changes description differs from its ordered column bindings".into(),
            ));
        }
        public
            .schema()
            .fields()
            .iter()
            .zip(execution.bindings())
            .map(|(field, ty)| {
                ColumnDef::from_value_type(field.name().clone(), ty.clone(), None)
                    .map_err(|error| SqlCompileError::Compilation(error.to_string()))
            })
            .collect()
    }
}
