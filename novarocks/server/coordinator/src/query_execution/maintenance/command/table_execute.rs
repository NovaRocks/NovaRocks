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

//! Bind an EXECUTE statement once and hand off to the original owners.

use std::time::SystemTime;

use super::*;
use crate::catalog_application::command::{IcebergTableMutation, PreparedIcebergTableMutation};
use crate::catalog_application::statement::{ColumnPath, connector_schema_path};
use crate::connector::metadata_maintenance::MetadataMaintenanceIntent;
use crate::mv::domain::ref_flow::{self, PreparedRefMutation, TrinoTagAction};
use crate::table_maintenance::{
    ParsedMaintenanceAction, ParsedMaintenanceStatement, result::MaintenanceReportShape,
};
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorExpireSnapshotsExecute, ConnectorRequestContext,
};
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorMaintenanceDuration,
    ConnectorMaintenanceRetention, DdlPropertyValue, LocalConnectorBindingKey,
};
use novarocks_connector_types::{
    ConnectorColumnPosition, ConnectorPropertyChange, ConnectorSchemaChange,
};
use novarocks_query::{
    admitted_query_context::QueryExecutionContext,
    api::CommandErrorKind,
    protocol_delivery::QuerySessionOutput as StatementResult,
    session_control::GovernedStatementAction,
    session_error::{QueryServiceError, QueryServiceErrorKind},
    sql::{
        lower_object_name,
        property_evaluation::DdlPropertyConstantPort,
        table_procedure::{
            BoundProcedureArgument, BoundProcedureValue, BoundTableProcedure,
            ProcedureArgumentDefault, ProcedureRetentionDuration, TableProcedureKind,
            invalid_procedure_argument,
        },
        trino_table_command::{bind_trino_materialized_view_execute, bind_trino_table_execute},
    },
};
use novarocks_result_types::ClientPresentationFamily;
use novarocks_scalar_types::PureCompileControl;
use novarocks_sql_parser::{
    Span,
    ast::{TrinoMaterializedViewExecute, TrinoTableExecute},
};
use novarocks_table_maintenance::MaintenanceTarget;

pub(crate) enum PreparedTableExecute {
    Action(Box<dyn GovernedStatementAction>),
    Metadata(MaintenanceCommandCall),
    AddFiles(crate::query_execution::dml::add_files::ResolvedAddFiles),
    Mutation(PreparedTableProcedureMutation),
    #[cfg(novarocks_dev_controls)]
    EqualityDelete(crate::query_execution::dml::delete::OwnedDeleteStatement),
}

pub(crate) enum PreparedTableProcedureMutation {
    Table(PreparedIcebergTableMutation),
    Reference(PreparedRefMutation),
}

impl PreparedTableProcedureMutation {
    pub(crate) fn execute(
        self,
        connector: &ConnectorRequestContext,
    ) -> Result<StatementResult, CommandError> {
        match self {
            Self::Table(mutation) => mutation.execute(connector),
            Self::Reference(mutation) => mutation.execute(connector),
        }
    }
}

pub(super) struct MetadataPreparation {
    pub(super) target: MaintenanceTarget,
    pub(super) planning: ConnectorControlPlanningPin,
    pub(super) intent: MetadataMaintenanceIntent,
    pub(super) mv_step: Option<super::super::MvMaintenanceStep>,
}

impl MaintenanceCommandExecutor {
    pub(crate) async fn check_table_procedure(
        access: &novarocks_access_control::StatementAccess,
        catalog: &str,
        table: novarocks_access_control::TableName,
        statement: &TrinoTableExecute,
        kind: TableProcedureKind,
    ) -> novarocks_access_control::AccessResult {
        let branch = statement.table.branch.as_ref().map(|id| id.value.clone());
        Self::check_procedure_access(
            access,
            catalog,
            table.clone(),
            branch.clone(),
            &statement.procedure_name.value,
        )
        .await?;
        if kind == TableProcedureKind::AddFiles {
            use novarocks_access_control::CatalogAction;
            access
                .check_catalog(catalog, CatalogAction::InsertIntoTable { table, branch })
                .await?;
        }
        Ok(())
    }

    /// Procedure authorization covers every declared target column, including
    /// columns the caller cannot select. Check before entering any action.
    pub(crate) async fn check_procedure_policies(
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
        let target = crate::catalog_application::resolver::resolve_existing_table_target(
            &self.kernel,
            &lower_object_name(&statement.table.name),
            current_catalog,
            database,
        )
        .map_err(crate::catalog_application::resolver::TargetResolutionError::into_service)?;
        let catalog = &target.catalog;
        let table = TableName::new(&target.namespace, &target.table);
        Self::check_target_policies(access, catalog, table, async {
            let project = |cause| {
                QueryServiceError::from_failure_cause(
                    novarocks_failure_types::SharedFailureCause::new(cause),
                )
            };
            let pin = crate::connector::acquire_metadata_planning_pin(
                self.kernel.connector_control().as_ref(),
                catalog,
            )
            .map_err(|e| QueryServiceError::new(QueryServiceErrorKind::Internal, e.to_string()))?;
            let context = crate::connector::context_for_planning_pin_typed(&pin, connector.clone())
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
        })
        .await
    }

    /// The same check applies to a public MV, never to its private backing tables.
    /// Delay schema work until the target has passed the row-filter check.
    pub(crate) async fn check_target_policies(
        access: &novarocks_access_control::StatementAccess,
        catalog: &str,
        table: novarocks_access_control::TableName,
        columns: impl std::future::Future<
            Output = Result<novarocks_access_control::Names, QueryServiceError>,
        >,
    ) -> Result<(), QueryServiceError> {
        use novarocks_access_control::ColumnMaskError;
        if !access.policy.may_supply_policies(catalog)? {
            return Ok(());
        }
        let unsupported = |reason: &str| {
            QueryServiceError::new(
                QueryServiceErrorKind::Unsupported,
                format!("Cannot execute table procedure on a table with {reason}"),
            )
        };
        if !access
            .policy
            .get_row_filters(&access.subject, catalog, &table)
            .await?
            .is_empty()
        {
            return Err(unsupported("row filters"));
        }
        let columns = columns.await?;
        match access
            .policy
            .get_column_masks(&access.subject, catalog, &table, &columns)
            .await
        {
            Ok(masks) if masks.is_empty() => Ok(()),
            Ok(_) | Err(ColumnMaskError::Duplicate { .. }) => Err(unsupported("column masks")),
            Err(ColumnMaskError::Access(e)) => Err(e.into()),
        }
    }

    pub(crate) async fn check_mv_procedure(
        access: &novarocks_access_control::StatementAccess,
        catalog: &str,
        view: novarocks_access_control::TableName,
        statement: &TrinoMaterializedViewExecute,
    ) -> novarocks_access_control::AccessResult {
        Self::check_procedure_access(access, catalog, view, None, &statement.procedure_name.value)
            .await
    }

    async fn check_procedure_access(
        access: &novarocks_access_control::StatementAccess,
        catalog: &str,
        target: novarocks_access_control::TableName,
        branch: Option<String>,
        procedure: &str,
    ) -> novarocks_access_control::AccessResult {
        use novarocks_access_control::CatalogAction;
        access
            .check_catalog(
                catalog,
                CatalogAction::ExecuteTableProcedure {
                    table: target.clone(),
                    procedure: procedure.to_lowercase(),
                },
            )
            .await?;
        // WHERE is rejected by the original binder for every supported procedure.
        access
            .check_select_from_columns(catalog, target, branch, Default::default())
            .await
    }

    /// The retained catalog supplies all statement-level inputs. No private
    /// table lookup or per-table default belongs to this projection.
    pub(crate) fn bind_mv_procedure(
        source: &str,
        statement: &TrinoMaterializedViewExecute,
        planning: &ConnectorControlPlanningPin,
        execution: &QueryExecutionContext,
        statement_started_at: SystemTime,
        constants: &mut dyn DdlPropertyConstantPort,
    ) -> Result<BoundMaintenanceProcedure, CommandError> {
        let descriptor = planning.binding().descriptor();
        let control =
            crate::query_execution::planning::sql_compile_control_from_execution(execution);
        let bound = bind_trino_materialized_view_execute(
            source,
            statement,
            &descriptor.connector_name,
            constants,
            descriptor.catalog_name.as_str(),
            &control,
        )
        .map_err(crate::query::procedure_command_error)?;
        project_maintenance(
            source,
            statement.span,
            bound,
            statement_started_at,
            &control,
            |property| session_minimum(execution, planning, property),
        )
        .map_err(crate::query::procedure_command_error)
    }

    /// Called in the original statement's preparation, with its own constant
    /// interpreter on the admitted CPU and the already-frozen request facts.
    pub(crate) fn prepare_trino_table_execute(
        &self,
        source: &str,
        statement: &Arc<TrinoTableExecute>,
        context: MaintenanceRequestContext<'_>,
        execution: &QueryExecutionContext,
        connector: &ConnectorRequestContext,
        statement_started_at: SystemTime,
        constants: &mut dyn DdlPropertyConstantPort,
        family: ClientPresentationFamily,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<PreparedTableExecute, CommandError> {
        let target = crate::catalog_application::resolver::resolve_existing_table_target(
            &self.kernel,
            &lower_object_name(&statement.table.name),
            context.current_catalog,
            context.current_database,
        )
        .map_err(maintenance_target_error)?;
        let selected_catalog_name = CatalogName::parse(&target.catalog)
            .map_err(TerminalError::from_original_cause)
            .map_err(crate::query::maintenance_command_error)?;
        let planning = self
            .kernel
            .connector_control()
            .acquire_current(&selected_catalog_name)
            .map_err(TerminalError::from_original_cause)
            .map_err(crate::query::maintenance_command_error)?;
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
        let control =
            crate::query_execution::planning::sql_compile_control_from_execution(execution);
        let bound = bind_trino_table_execute(
            source,
            statement,
            connector_name,
            constants,
            &target.catalog,
            &control,
        )
        .map_err(crate::query::procedure_command_error)?;
        #[cfg(novarocks_dev_controls)]
        if bound.declaration().kind() == TableProcedureKind::AddEqualityDelete {
            use crate::query_execution::dml::delete::{
                OwnedDeleteStatement, ResolvedEqualityDeleteTarget,
                equality::PreparedEqualityDelete,
            };
            let statement = PreparedEqualityDelete::from_bound(source, statement, bound, &control)
                .map_err(crate::query::procedure_command_error)?;
            return Ok(PreparedTableExecute::EqualityDelete(
                OwnedDeleteStatement::TrinoEquality {
                    statement,
                    resolved: ResolvedEqualityDeleteTarget { target, planning },
                },
            ));
        }
        let procedure = project_bound(
            source,
            statement.span,
            bound,
            statement_started_at,
            &control,
            |property| session_minimum(execution, &planning, property),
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
        .map_err(crate::query::procedure_command_error)?;

        let procedure = match procedure {
            Procedure::Maintenance(procedure) => procedure,
            Procedure::AddFiles(arguments) => {
                return Ok(PreparedTableExecute::AddFiles(
                    crate::query_execution::dml::add_files::ResolvedAddFiles {
                        target,
                        planning,
                        arguments,
                    },
                ));
            }

            Procedure::CatalogMutation(mutation) => {
                return Ok(PreparedTableExecute::Mutation(
                    PreparedTableProcedureMutation::Table(PreparedIcebergTableMutation {
                        target,
                        catalog_name: selected_catalog_name,
                        planning,
                        mutation,
                        storage_observation: self.kernel.mv_storage_observation().clone(),
                    }),
                ));
            }

            Procedure::Tag(action) => {
                let prepared = ref_flow::prepare_resolved_tag(
                    self.kernel.mv_storage_observation().as_ref(),
                    &target,
                    planning,
                    action,
                    connector,
                )?;
                return Ok(PreparedTableExecute::Mutation(
                    PreparedTableProcedureMutation::Reference(prepared),
                ));
            }
        };

        let target = MaintenanceTarget {
            catalog: target.catalog,
            namespace: target.namespace,
            table: target.table,
        };
        self.prepare_bound_maintenance(
            context,
            execution,
            connector,
            target,
            planning,
            procedure,
            family,
            None,
            #[cfg(novarocks_dev_controls)]
            observation,
        )
    }

    pub(crate) fn prepare_bound_maintenance(
        &self,
        context: MaintenanceRequestContext<'_>,
        execution: &QueryExecutionContext,
        connector: &ConnectorRequestContext,
        target: MaintenanceTarget,
        planning: ConnectorControlPlanningPin,
        procedure: BoundMaintenanceProcedure,
        family: ClientPresentationFamily,
        mv_step: Option<super::super::MvMaintenanceStep>,
        #[cfg(novarocks_dev_controls)] observation: Option<
            crate::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Result<PreparedTableExecute, CommandError> {
        let mv_target = mv_step.as_ref().map(|step| step.target.constraint());
        match procedure {
            BoundMaintenanceProcedure::Optimize {
                file_size_threshold_bytes,
            } => super::super::rewrite_job::direct::prepare_resolved_optimize(
                &self.kernel,
                RequestScopedMaintenanceEngine::new(
                    self.kernel.clone(),
                    execution.clone(),
                    connector.clone(),
                )
                .with_mv_step(mv_step),
                target,
                file_size_threshold_bytes,
                &planning,
                execution,
                family,
                #[cfg(novarocks_dev_controls)]
                observation,
            )
            .map(PreparedTableExecute::Action)
            .map_err(crate::query::maintenance_command_error),
            BoundMaintenanceProcedure::RemoveOrphanFiles {
                older_than_ms,
                retention,
            } => super::super::cleanup_action::prepare(
                &self.kernel,
                target,
                older_than_ms,
                retention,
                planning,
                execution,
                connector,
                family,
                mv_step,
            )
            .map(PreparedTableExecute::Action)
            .map_err(crate::query::maintenance_command_error),
            BoundMaintenanceProcedure::RewriteManifests => self.prepare_bound_metadata(
                context,
                execution,
                connector,
                target,
                planning,
                ParsedMaintenanceAction::RewriteManifests {
                    use_caching: None,
                    spec_id: None,
                },
                MetadataMaintenanceIntent::TrinoOptimizeManifests { mv_target },
                mv_step,
            ),
            BoundMaintenanceProcedure::ExpireSnapshots {
                older_than_ms,
                retain_last,
                inputs,
            } => self.prepare_bound_metadata(
                context,
                execution,
                connector,
                target,
                planning,
                ParsedMaintenanceAction::ExpireSnapshots {
                    older_than_ms: Some(older_than_ms),
                    retain_last,
                },
                MetadataMaintenanceIntent::TrinoExpireSnapshots {
                    mv_target,
                    older_than_ms,
                    retain_last,
                    inputs,
                },
                mv_step,
            ),
        }
    }

    fn prepare_bound_metadata(
        &self,
        context: MaintenanceRequestContext<'_>,
        execution: &QueryExecutionContext,
        connector: &ConnectorRequestContext,
        target: MaintenanceTarget,
        planning: ConnectorControlPlanningPin,
        action: ParsedMaintenanceAction,
        intent: MetadataMaintenanceIntent,
        mv_step: Option<super::super::MvMaintenanceStep>,
    ) -> Result<PreparedTableExecute, CommandError> {
        let lease = self
            .kernel
            .connector_control()
            .acquire_exact_metadata_maintenance(planning.control_runtime_id())
            .map_err(TerminalError::from_original_cause)
            .map_err(crate::query::maintenance_command_error)?;
        let name_parts = vec![
            target.catalog.clone(),
            target.namespace.clone(),
            target.table.clone(),
        ];
        self.prepare_metadata_source(
            ParsedMaintenanceStatement { name_parts, action },
            context,
            execution,
            connector,
            lease,
            MetadataPreparation {
                target,
                planning,
                intent,
                mv_step,
            },
        )
        .map(PreparedTableExecute::Metadata)
    }
}

#[derive(Debug, PartialEq)]
enum Procedure {
    Maintenance(BoundMaintenanceProcedure),
    AddFiles(crate::query_execution::dml::add_files::AddFilesArguments),
    CatalogMutation(IcebergTableMutation),
    Tag(TrinoTagAction),
}

/// One immutable binding can prepare multiple operations. An absent
/// retain_last stays absent until the connector prepares that particular table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BoundMaintenanceProcedure {
    Optimize {
        file_size_threshold_bytes: u64,
    },
    RewriteManifests,
    ExpireSnapshots {
        older_than_ms: i64,
        retain_last: Option<u32>,
        inputs: ConnectorExpireSnapshotsExecute,
    },
    RemoveOrphanFiles {
        older_than_ms: i64,
        retention: ConnectorMaintenanceRetention,
    },
}

impl BoundMaintenanceProcedure {
    pub(crate) fn kind(self) -> TableProcedureKind {
        match self {
            Self::Optimize { .. } => TableProcedureKind::Optimize,
            Self::RewriteManifests => TableProcedureKind::OptimizeManifests,
            Self::ExpireSnapshots { .. } => TableProcedureKind::ExpireSnapshots,
            Self::RemoveOrphanFiles { .. } => TableProcedureKind::RemoveOrphanFiles,
        }
    }

    pub(crate) fn report_shape(self) -> MaintenanceReportShape {
        match self {
            Self::Optimize { .. } => MaintenanceReportShape::Optimize,
            Self::RewriteManifests => MaintenanceReportShape::OptimizeManifests,
            Self::ExpireSnapshots { .. } => MaintenanceReportShape::ExpireSnapshots,
            Self::RemoveOrphanFiles { .. } => MaintenanceReportShape::OrphanCleanup,
        }
    }
}

fn project_schema_change(
    source: &str,
    span: Span,
    bound: BoundTableProcedure<'_>,
) -> Result<ConnectorSchemaChange, QueryServiceError> {
    let kind = bound.declaration().kind();
    let mut arguments = bound.into_arguments();
    let mut next_text = || match arguments.next().map(|(_, argument)| argument) {
        Some(BoundProcedureArgument::Present {
            value: BoundProcedureValue::Value(DdlPropertyValue::Varchar(text)),
            span: argument_span,
        }) => Ok(Some((text, argument_span.unwrap_or(span)))),
        Some(BoundProcedureArgument::Omitted | BoundProcedureArgument::ExplicitDefault(_)) => {
            Ok(None)
        }
        _ => Err(invariant()),
    };
    let invalid = |location, message: &str| invalid_procedure_argument(source, location, message);
    let (column, column_span) = next_text()?.ok_or_else(|| invalid(span, "Column is required"))?;
    let path = ColumnPath::parse(&column).map_err(|error| invalid(column_span, &error))?;
    let path = connector_schema_path(path);
    if kind == TableProcedureKind::SetColumnNotNull {
        return Ok(ConnectorSchemaChange::SetColumnNullability {
            path,
            nullable: false,
        });
    }

    let (position, position_span) =
        next_text()?.ok_or_else(|| invalid(span, "Position is required"))?;
    let reference = next_text()?;
    let position = match (position.to_ascii_uppercase().as_str(), reference) {
        ("FIRST", None) => ConnectorColumnPosition::First,
        ("FIRST", Some((_, reference_span))) => {
            return Err(invalid(
                reference_span,
                "FIRST does not take a reference column",
            ));
        }
        (order @ ("AFTER" | "BEFORE"), Some((reference, reference_span))) => {
            let reference =
                ColumnPath::parse(&reference).map_err(|error| invalid(reference_span, &error))?;
            // The existing schema mutation selects the reference leaf in the
            // moved column's parent. The authored path is validated first.
            let column = Arc::from(reference.last().ok_or_else(invariant)?);
            if order == "AFTER" {
                ConnectorColumnPosition::After { column }
            } else {
                ConnectorColumnPosition::Before { column }
            }
        }
        ("AFTER" | "BEFORE", None) => {
            return Err(invalid(span, "AFTER and BEFORE require a reference column"));
        }
        _ => {
            return Err(invalid(
                position_span,
                "Position must be FIRST, AFTER, or BEFORE",
            ));
        }
    };
    Ok(ConnectorSchemaChange::ReorderColumn { path, position })
}

fn project_property_unsets(
    source: &str,
    span: Span,
    bound: BoundTableProcedure<'_>,
    control: &dyn PureCompileControl,
    prepare: impl FnOnce(&[String], bool) -> Result<Vec<ConnectorPropertyChange>, ConnectorError>,
) -> Result<Vec<ConnectorPropertyChange>, QueryServiceError> {
    let mut arguments = bound.into_arguments();
    let Some((
        _,
        BoundProcedureArgument::Present {
            value: BoundProcedureValue::Value(DdlPropertyValue::ArrayVarchar(keys)),
            span: key_span,
        },
    )) = arguments.next()
    else {
        return Err(invalid_procedure_argument(
            source,
            span,
            "A keys array is required",
        ));
    };
    let key_span = key_span.unwrap_or(span);
    if keys.is_empty() {
        return Err(invalid_procedure_argument(
            source,
            key_span,
            "Keys must not be empty",
        ));
    }
    let mut non_null_keys = Vec::with_capacity(keys.len());
    for key in keys {
        control
            .checkpoint(novarocks_scalar_types::CompilePhase::Validate, 1)
            .map_err(QueryServiceError::from_compile_control)?;
        non_null_keys.push(key.ok_or_else(|| {
            invalid_procedure_argument(source, key_span, "Keys must not contain NULL")
        })?);
    }
    let Some((slot, argument)) = arguments.next() else {
        return Err(invariant());
    };
    let if_exists = match argument {
        BoundProcedureArgument::Present {
            value: BoundProcedureValue::Value(DdlPropertyValue::Boolean(value)),
            ..
        } => value,
        BoundProcedureArgument::Omitted | BoundProcedureArgument::ExplicitDefault(_) => {
            let Some(ProcedureArgumentDefault::Boolean(value)) = slot.default else {
                return Err(invariant());
            };
            value
        }
        BoundProcedureArgument::Present {
            span: argument_span,
            ..
        } => {
            return Err(invalid_procedure_argument(
                source,
                argument_span.unwrap_or(span),
                "If_exists requires a non-null BOOLEAN",
            ));
        }
    };
    prepare(&non_null_keys, if_exists).map_err(|error| {
        if error.kind() == ConnectorErrorKind::InvalidRequest {
            invalid_procedure_argument(source, key_span, error.to_string())
        } else {
            QueryServiceError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(
                error,
            ))
        }
    })
}

fn project_bound(
    source: &str,
    span: Span,
    bound: BoundTableProcedure<'_>,
    statement_started_at: SystemTime,
    control: &dyn PureCompileControl,
    minimum: impl FnOnce(&str) -> Result<Option<ConnectorMaintenanceDuration>, QueryServiceError>,
    prepare_unsets: impl FnOnce(&[String], bool) -> Result<Vec<ConnectorPropertyChange>, ConnectorError>,
) -> Result<Procedure, QueryServiceError> {
    let kind = bound.declaration().kind();
    match kind {
        TableProcedureKind::Optimize
        | TableProcedureKind::OptimizeManifests
        | TableProcedureKind::ExpireSnapshots
        | TableProcedureKind::RemoveOrphanFiles => {
            project_maintenance(source, span, bound, statement_started_at, control, minimum)
                .map(Procedure::Maintenance)
        }
        TableProcedureKind::AddFiles => {
            use crate::query_execution::dml::add_files::AddFilesArguments;

            let mut arguments = AddFilesArguments::default();
            for (slot, value) in bound.into_arguments() {
                match (slot.name, value) {
                    (
                        "location",
                        BoundProcedureArgument::Present {
                            value: BoundProcedureValue::Value(DdlPropertyValue::Varchar(location)),
                            ..
                        },
                    ) => arguments.location = Some(location.into()),
                    (
                        "format",
                        BoundProcedureArgument::Present {
                            value: BoundProcedureValue::AddFilesFormat(format),
                            ..
                        },
                    ) => arguments.format = Some(format),
                    (
                        "recursive_directory",
                        BoundProcedureArgument::Present {
                            value: BoundProcedureValue::AddFilesRecursion(recursion),
                            ..
                        },
                    ) => arguments.recursion = recursion,
                    (
                        _,
                        BoundProcedureArgument::Omitted
                        | BoundProcedureArgument::ExplicitDefault(_),
                    ) => {}
                    _ => return Err(invariant()),
                }
            }
            Ok(Procedure::AddFiles(arguments))
        }
        TableProcedureKind::MoveColumn | TableProcedureKind::SetColumnNotNull => {
            project_schema_change(source, span, bound)
                .map(IcebergTableMutation::Schema)
                .map(Procedure::CatalogMutation)
        }
        TableProcedureKind::UnsetExtraProperties => {
            project_property_unsets(source, span, bound, control, prepare_unsets)
                .map(IcebergTableMutation::UnsetProperties)
                .map(Procedure::CatalogMutation)
        }
        TableProcedureKind::CreateTag | TableProcedureKind::DropTag => {
            ref_flow::project_trino_tag(source, span, bound).map(Procedure::Tag)
        }
        #[cfg(novarocks_dev_controls)]
        TableProcedureKind::AddEqualityDelete => Err(invariant()),
    }
}

fn project_maintenance(
    source: &str,
    span: Span,
    bound: BoundTableProcedure<'_>,
    statement_started_at: SystemTime,
    control: &dyn PureCompileControl,
    minimum: impl FnOnce(&str) -> Result<Option<ConnectorMaintenanceDuration>, QueryServiceError>,
) -> Result<BoundMaintenanceProcedure, QueryServiceError> {
    use novarocks_connector_types::{
        EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY,
        REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY,
    };

    let kind = bound.declaration().kind();
    let property = match kind {
        TableProcedureKind::Optimize => {
            let (slot, argument) = bound.into_arguments().next().ok_or_else(invariant)?;
            let file_size_threshold_bytes = match argument {
                BoundProcedureArgument::Present {
                    value: BoundProcedureValue::FileSizeThreshold(size),
                    ..
                } => size.bytes(),
                BoundProcedureArgument::Omitted | BoundProcedureArgument::ExplicitDefault(_) => {
                    let Some(ProcedureArgumentDefault::DataSizeBytes(bytes)) = slot.default else {
                        return Err(invariant());
                    };
                    bytes
                }
                _ => return Err(invariant()),
            };
            return Ok(BoundMaintenanceProcedure::Optimize {
                file_size_threshold_bytes,
            });
        }
        TableProcedureKind::OptimizeManifests => {
            return Ok(BoundMaintenanceProcedure::RewriteManifests);
        }
        TableProcedureKind::ExpireSnapshots => EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY,
        TableProcedureKind::RemoveOrphanFiles => REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY,
        _ => return Err(invariant()),
    };

    let mut retention = None;
    let mut retain_last = None;
    let mut clean_expired_metadata = false;
    for (slot, argument) in bound.into_arguments() {
        match (slot.name, argument) {
            (
                "retention_threshold",
                BoundProcedureArgument::Present {
                    value: BoundProcedureValue::RetentionDuration(duration),
                    span: Some(value_span),
                },
            ) => retention = Some((duration, value_span)),
            ("retention_threshold", default_argument) => {
                let Some(ProcedureArgumentDefault::Varchar(default)) = slot.default else {
                    return Err(invariant());
                };
                let value_span = match default_argument {
                    BoundProcedureArgument::Omitted => span,
                    BoundProcedureArgument::ExplicitDefault(value_span) => value_span,
                    _ => return Err(invariant()),
                };
                retention = Some((
                    ProcedureRetentionDuration::parse(source, value_span, default, control)?,
                    value_span,
                ));
            }
            (_, BoundProcedureArgument::Omitted | BoundProcedureArgument::ExplicitDefault(_)) => {}
            (
                "retain_last",
                BoundProcedureArgument::Present {
                    value: BoundProcedureValue::Value(DdlPropertyValue::Integer(value)),
                    ..
                },
            ) => retain_last = Some(u32::try_from(value).map_err(|_| invariant())?),
            (
                "clean_expired_metadata",
                BoundProcedureArgument::Present {
                    value: BoundProcedureValue::Value(DdlPropertyValue::Boolean(value)),
                    ..
                },
            ) => clean_expired_metadata = value,
            _ => return Err(invariant()),
        }
    }
    let (retention, value_span) = retention.ok_or_else(invariant)?;
    let older_than_ms =
        relative_cutoff(source, value_span, &retention, statement_started_at, kind)?;
    let retention = ConnectorMaintenanceRetention {
        requested: retention.connector_duration(),
        session_minimum: minimum(property)?,
    };
    match kind {
        TableProcedureKind::ExpireSnapshots => Ok(BoundMaintenanceProcedure::ExpireSnapshots {
            older_than_ms,
            retain_last,
            inputs: ConnectorExpireSnapshotsExecute {
                retention,
                clean_expired_metadata,
            },
        }),
        TableProcedureKind::RemoveOrphanFiles => Ok(BoundMaintenanceProcedure::RemoveOrphanFiles {
            older_than_ms,
            retention,
        }),
        _ => Err(invariant()),
    }
}

fn session_minimum(
    execution: &QueryExecutionContext,
    planning: &ConnectorControlPlanningPin,
    property: &str,
) -> Result<Option<ConnectorMaintenanceDuration>, QueryServiceError> {
    use novarocks_query::sql::session::registry::SessionPropertyValue;
    let binding = planning.binding();
    let key = LocalConnectorBindingKey {
        catalog_name: binding.descriptor().catalog_name.clone(),
        incarnation: binding.incarnation(),
    };
    match execution
        .session_property_inputs()
        .read_catalog_override_for_binding(&key, property)
    {
        None => Ok(None),
        Some(SessionPropertyValue::Varchar(value)) => ConnectorMaintenanceDuration::parse(value)
            .map(Some)
            .ok_or_else(invariant),
        Some(_) => Err(invariant()),
    }
}

fn relative_cutoff(
    source: &str,
    span: Span,
    duration: &ProcedureRetentionDuration,
    statement_started_at: SystemTime,
    procedure: TableProcedureKind,
) -> Result<i64, QueryServiceError> {
    let millis = duration.rounded_millis().ok_or_else(|| {
        invalid_procedure_argument(
            source,
            span,
            "Table procedure retention_threshold is too large",
        )
    })?;
    let started_ms = statement_started_at
        .duration_since(SystemTime::UNIX_EPOCH)
        .ok()
        .and_then(|started| i64::try_from(started.as_millis()).ok())
        .ok_or_else(|| {
            QueryServiceError::new(
                QueryServiceErrorKind::Internal,
                "Statement start time cannot be represented as Unix epoch milliseconds",
            )
        })?;
    let cutoff_ms = started_ms
        .checked_sub(millis)
        .filter(|cutoff| match procedure {
            TableProcedureKind::ExpireSnapshots => *cutoff >= 0,
            TableProcedureKind::RemoveOrphanFiles => *cutoff > 0,
            _ => unreachable!("only the retention procedures have a relative cutoff"),
        });
    cutoff_ms.ok_or_else(|| {
        invalid_procedure_argument(
            source,
            span,
            "Table procedure retention_threshold produces a cutoff outside the supported timestamp range",
        )
    })
}

fn invariant() -> QueryServiceError {
    QueryServiceError::new(
        QueryServiceErrorKind::Internal,
        "Table procedure value differs from its declaration",
    )
}

#[cfg(test)]
mod tests;
