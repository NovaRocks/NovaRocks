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

use super::{PreparedTableProcedureMutation, project_property_unsets, project_schema_change};
use crate::{
    command::{IcebergTableMutation, PreparedIcebergTableMutation},
    ref_flow,
    resolver::{CatalogAdmission, TargetResolutionError, resolve_existing_table_target},
};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{CatalogName, ConnectorError, ConnectorErrorKind};
use novarocks_query::{
    admitted_query_context::RequestContext,
    api::{CommandError, CommandErrorKind},
    command_result::{procedure_command_error, product_command_error},
    service::{
        command_worker::{CommandWork, WorkerInput, execute_synchronous_stage},
        table_operation::{BoundCall, ProcedureCatalog, ProcedureResult, ProcedureTarget},
    },
    sql::lower_object_name,
};
use novarocks_sql_parser::ast::TrinoTableExecute;
use std::sync::Arc;

pub struct CatalogProcedures {
    pub catalog: Option<Arc<dyn crate::CatalogApplicationPort>>,
    pub controls: Arc<dyn novarocks_connector_api::connector::ConnectorControlRegistry>,
    pub protection: Arc<dyn crate::protection::TableProtection>,
}
impl CatalogAdmission for CatalogProcedures {
    fn catalog_application(&self) -> Option<&dyn crate::CatalogApplicationPort> {
        self.catalog.as_deref()
    }
}
fn original(
    error: impl novarocks_failure_types::FailureProjection + std::error::Error + Send + Sync + 'static,
) -> CommandError {
    CommandError::from_failure_cause(
        novarocks_failure_types::SharedFailureCause::from_static_detail(
            error,
            "table-maintenance original operation failed",
        ),
    )
}
use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};
#[async_trait::async_trait]
impl ProcedureCatalog for CatalogProcedures {
    async fn check_procedure_policies(
        &self,
        access: &novarocks_access_control::StatementAccess,
        statement: &TrinoTableExecute,
        current_catalog: Option<&str>,
        database: &str,
        connector: &ConnectorRequestContext,
    ) -> Result<(), QueryServiceError> {
        use novarocks_access_control::TableName;
        use novarocks_connector_api::connector::{ConnectorTableRequest, ConnectorTableResolution};
        use novarocks_connector_types::ConnectorTableIdentity;
        let target = crate::resolver::resolve_existing_table_target(
            self,
            &lower_object_name(&statement.table.name),
            current_catalog,
            database,
        )
        .map_err(crate::resolver::TargetResolutionError::into_service)?;
        let catalog = &target.catalog;
        let table = TableName::new(&target.namespace, &target.table);
        novarocks_query::sql::table_operation::check_target_policies(
            access,
            catalog,
            table,
            async {
                let project = |cause| {
                    QueryServiceError::from_failure_cause(
                        novarocks_failure_types::SharedFailureCause::new(cause),
                    )
                };
                let pin = crate::connector::acquire_metadata_planning_pin(
                    self.controls.as_ref(),
                    catalog,
                )
                .map_err(|e| {
                    QueryServiceError::new(QueryServiceErrorKind::Internal, e.to_string())
                })?;
                let context =
                    novarocks_query::preparation::request::context_for_planning_pin_typed(
                        &pin,
                        connector.clone(),
                    )
                    .map_err(project)?;
                let metadata = crate::connector::schema_creation::load_coordinator_table_async(
                    pin.binding().metadata().as_ref(),
                    ConnectorTableRequest {
                        table: ConnectorTableIdentity {
                            catalog_name: pin.binding().descriptor().catalog_name.clone(),
                            namespace: target.namespace.into(),
                            table: target.table.into(),
                        },
                        resolution: ConnectorTableResolution::StrictBaseTable,
                        context,
                    },
                )
                .await
                .map_err(project)?;
                let columns = metadata
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect();
                Ok(columns)
            },
        )
        .await
    }

    fn resolve(
        &self,
        statement: &TrinoTableExecute,
        request: &RequestContext,
    ) -> Result<ProcedureTarget, CommandError> {
        let target = resolve_existing_table_target(
            self,
            &lower_object_name(&statement.table.name),
            request.session().current_catalog(),
            request.session().current_database(),
        )
        .map_err(|err| match err {
            TargetResolutionError::Message(message) => CommandError::from(message),
            TargetResolutionError::Unsupported(error) => original(error),
        })?;
        let selected_catalog_name = CatalogName::parse(&target.catalog).map_err(original)?;
        let planning = self
            .controls
            .acquire_current(&selected_catalog_name)
            .map_err(original)?;
        let descriptor = planning.binding().descriptor();
        let connector_name = &descriptor.connector_name;
        if connector_name != &target.connector_name
            || descriptor.catalog_name != selected_catalog_name
        {
            return Err(CommandError::new(
                CommandErrorKind::Conflict,
                "Table procedure catalog admission does not match its retained generation",
            ));
        }

        Ok(ProcedureTarget {
            target,
            selected_catalog_name,
            planning,
        })
    }
    fn schema(&self, call: BoundCall<'_>) -> ProcedureResult {
        let mutation = project_schema_change(call.source, call.statement.span, call.bound)
            .map(IcebergTableMutation::Schema)
            .map_err(procedure_command_error)?;
        self.mutation(
            call.selection,
            mutation,
            call.command.connector_context().clone(),
        )
    }
    fn unset_properties(&self, call: BoundCall<'_>) -> ProcedureResult {
        let planning = &call.selection.planning;
        let mutation=project_property_unsets(call.source,call.statement.span,call.bound,call.control,
            |keys, if_exists| {
                planning
                    .binding()
                    .mutation()
                    .ok_or_else(|| {
                        ConnectorError::new(
                            ConnectorErrorKind::Unsupported,
                            "table procedure requires this catalog generation's mutation capability",
                        )
                    })?
                    .prepare_extra_property_unsets(keys, if_exists)
            },
        )

        .map(IcebergTableMutation::UnsetProperties).map_err(procedure_command_error)?;
        self.mutation(
            call.selection,
            mutation,
            call.command.connector_context().clone(),
        )
    }
    fn tag(&self, call: BoundCall<'_>) -> ProcedureResult {
        let action = ref_flow::project_trino_tag(call.source, call.statement.span, call.bound)
            .map_err(procedure_command_error)?;
        let connector = call.command.connector_context();
        let prepared = ref_flow::prepare_resolved_tag(
            self.protection.as_ref(),
            &call.selection.target,
            call.selection.planning,
            action,
            connector,
        )?;
        prepare_worker(
            PreparedTableProcedureMutation::Reference(prepared),
            connector.clone(),
        )
    }
}
impl CatalogProcedures {
    fn mutation(
        &self,
        selection: ProcedureTarget,
        mutation: IcebergTableMutation,
        connector: ConnectorRequestContext,
    ) -> ProcedureResult {
        let prepared = PreparedIcebergTableMutation {
            if_table_exists: false,
            column_condition: novarocks_connector_types::ColumnCondition::Unconditional,
            target: selection.target,
            catalog_name: selection.selected_catalog_name,
            planning: selection.planning,
            mutation,
            protection: self.protection.clone(),
        };
        prepare_worker(PreparedTableProcedureMutation::Table(prepared), connector)
    }
}
fn prepare_worker(
    prepared: PreparedTableProcedureMutation,
    connector: ConnectorRequestContext,
) -> ProcedureResult {
    Ok(Box::new(move |_| {
        Ok(CommandWork::Worker(Box::new(
            move |WorkerInput {
                      executor,
                      cancellation,
                      owner,
                      window,
                      start,
                  }| {
                Box::pin(async move {
                    execute_synchronous_stage(
                        executor,
                        cancellation,
                        owner,
                        window,
                        start,
                        move || prepared.execute(&connector).map_err(product_command_error),
                    )
                    .await
                    .map(|(result, owner, _window)| (result, owner))
                })
            },
        )))
    }))
}
