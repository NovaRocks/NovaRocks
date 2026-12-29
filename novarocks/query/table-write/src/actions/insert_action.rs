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

//! INSERT retains its original statement preparation and compilation authors.

use super::write_action::{self, WriteCompletion, WriteStatementFamily, WriteStatementStart};
use super::*;
use crate::attempt::DmlPublicationAttempt;
use crate::compiler::PreparedDmlWriteAssembly;
use crate::execution::iceberg_writer;
use crate::execution::iceberg_writer::PreparedIcebergWrite;
use crate::execution::insert::InsertStatementInput;
use crate::planning::WriteSource;
use crate::write_session::WriteBeginReceiving;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_query::io_admission::MetadataIoAdmission;
use novarocks_query::logical_execution::InitialComputationReservation;
use novarocks_query::session_control::GovernedStatementAction;

struct InsertFamily;

impl WriteStatementFamily for InsertFamily {
    type Input = PreparationInput;
    type Prepared = PreparedIcebergWrite;

    fn completion(_input: &PreparationInput) -> WriteCompletion {
        WriteCompletion::Counted
    }

    async fn prepare(
        input: Arc<PreparationInput>,
    ) -> Result<Arc<PreparedIcebergWrite>, crate::dml::error::DmlExecutionError> {
        use novarocks_connector_api::connector::{ConnectorTableRequest, ConnectorTableResolution};
        use novarocks_connector_types::ConnectorTableIdentity;
        let context = novarocks_query::preparation::request::context_for_planning_pin(
            &input.planning_pin,
            input.context.clone(),
        )?;
        let table = novarocks_catalog::connector::schema_creation::load_coordinator_table_async(
            input.planning_pin.binding().metadata().as_ref(),
            ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name: input
                        .planning_pin
                        .binding()
                        .descriptor()
                        .catalog_name
                        .clone(),
                    namespace: Arc::from(input.target.namespace.as_str()),
                    table: Arc::from(input.target.table.as_str()),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: context.clone(),
            },
        )
        .await
        .map_err(|e| e.to_string())?;
        input
            .kernel
            .protection()
            .check_target_async(
                &input.planning_pin,
                &input.target,
                crate::protection::WriteMutation::Insert,
                context.clone(),
            )
            .await?;
        let resolved = crate::backend::ResolvedTable {
            columns: crate::execution::insert::insert_columns_from_connector_metadata(&table)?,
        };
        check_columns(&input.command, &resolved)?;
        iceberg_writer::prepare_iceberg_write_async(
            &input.kernel,
            &input.target,
            resolved,
            Arc::clone(&input.command),
            &input.reference,
            input.execution.clone(),
            &context,
            crate::write_target::ConnectorWriteTargetBinding::new(
                table,
                input.planning_pin.clone(),
            ),
            Arc::clone(&input.bindings),
            Arc::clone(&input.begin_receiving),
        )
        .await
        .map(Arc::new)
    }
    async fn compile(
        prepared: Arc<PreparedIcebergWrite>,
        source: Arc<WriteSource>,
        options: QueryOptions,
    ) -> Result<PreparedDmlWriteAssembly, crate::dml::error::DmlExecutionError> {
        prepared
            .prepare_assembly_for_execution_async(source.as_ref(), Some(options))
            .await
    }
}

/// Validate the ordinary connector write declaration without beginning a write session.
pub async fn describe(
    kernel: &crate::kernel::DmlExecutionKernel,
    input: crate::execution::insert::InsertDescriptionInput,
) -> Result<
    crate::execution::insert::PreparedInsertDescription,
    novarocks_query::session_error::QueryServiceError,
> {
    use crate::execution::insert::PreparedInsertDescription;
    use novarocks_connector_api::connector::{
        ConnectorTableRequest, ConnectorTableResolution, ConnectorWriteInputRequest,
        ConnectorWriteIntent,
    };
    use novarocks_connector_types::ConnectorTableIdentity;
    use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};
    use novarocks_sql::analyze_error::AnalyzeError;
    use novarocks_sql::compiler::{SqlWriteAssignmentSite, SqlWriteAssignments};

    let session = input.request.session();
    let InsertTarget {
        target,
        pin,
        bindings,
    } = resolve_insert_target(
        kernel,
        input.command.target.parts.clone(),
        session.current_catalog(),
        session.current_database(),
    )
    .map_err(novarocks_catalog::resolver::TargetResolutionError::into_service)?;
    let internal = |message| QueryServiceError::new(QueryServiceErrorKind::Internal, message);
    let context =
        novarocks_query::preparation::request::context_for_planning_pin(&pin, input.connector)
            .map_err(internal)?;
    let table = novarocks_catalog::connector::schema_creation::load_coordinator_table_async(
        pin.binding().metadata().as_ref(),
        ConnectorTableRequest {
            table: ConnectorTableIdentity {
                catalog_name: pin.binding().descriptor().catalog_name.clone(),
                namespace: Arc::from(target.namespace.as_str()),
                table: Arc::from(target.table.as_str()),
            },
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: context.clone(),
        },
    )
    .await
    .map_err(|cause| {
        let missing = cause.kind() == novarocks_connector_types::ConnectorErrorKind::NotFound;
        let original = novarocks_failure_types::SharedFailureCause::new(cause);
        if missing {
            QueryServiceError::from_user_error_with_cause(
                AnalyzeError::unknown_table(
                    format!(
                        "Table '{}.{}.{}' does not exist",
                        target.catalog, target.namespace, target.table
                    ),
                    input.target_span,
                )
                .to_user_error(Some(&input.source)),
                original,
            )
        } else {
            QueryServiceError::from_failure_cause(original)
        }
    })?;
    kernel
        .protection()
        .check_target_async(
            &pin,
            &target,
            crate::protection::WriteMutation::Insert,
            context.clone(),
        )
        .await
        .map_err(|cause| internal(cause.to_string()))?;
    let resolved = crate::backend::ResolvedTable {
        columns: crate::execution::insert::insert_columns_from_connector_metadata(&table)
            .map_err(internal)?,
    };
    let write_target = crate::write_target::ConnectorWriteTargetBinding::new(table, pin);
    use crate::execution::target_policy::{self, Operation};
    let project = |error: crate::dml::error::DmlExecutionError| {
        routed_execution_service_error(
            dml_result::<()>(Err(error.into_dml_error(Some(&input.source)))).unwrap_err(),
        )
    };
    check_columns(&input.command, &resolved).map_err(project)?;
    let policies = target_policy::select(
        kernel,
        &target,
        &write_target,
        input.request.execution(),
        &context,
        Operation::Insert,
    )
    .await
    .map_err(project)?;
    let write_lease = write_target.derive_write_lease().map_err(internal)?;
    let target_ref = match &input.reference {
        crate::dml::insert::InsertTargetRef::Main => "main",
        crate::dml::insert::InsertTargetRef::Branch(name) => name,
    };
    let (query, fields) = iceberg_writer::build_iceberg_write_plan(
        &write_lease,
        target_ref,
        ConnectorWriteIntent::Append,
        &context,
        &resolved,
        &input.command.columns,
        &input.command.source,
        write_target.metadata(),
        input.target_span,
    )
    .map_err(project)?;
    let ConnectorWriteInputRequest::Data { fields } = fields else {
        return Err(internal(
            "INSERT description expected its ordinary data field declaration".to_owned(),
        ));
    };
    let sites = fields
        .iter()
        .enumerate()
        .map(|(ordinal, field)| {
            let binding = field.execution_type().ok_or_else(|| {
                internal("INSERT description has no exact target declaration".to_owned())
            })?;
            SqlWriteAssignmentSite::try_new(
                ordinal,
                binding.clone(),
                field.storage_type().cloned(),
                &input.control,
            )
            .map_err(|cause| internal(cause.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut assignments = SqlWriteAssignments::try_new(sites.into_boxed_slice(), &input.control)
        .map_err(|cause| internal(cause.to_string()))?;
    assignments.mark_insert_source();
    if !policies.filters.is_empty() {
        if let Some(policy) = iceberg_writer::insert_policy(
            kernel,
            &target,
            &write_target,
            input.request.execution(),
            &context,
            target_ref,
            policies,
            &bindings,
            fields.iter().map(|f| f.field().name().clone()).collect(),
        )
        .map_err(project)?
        {
            assignments.set_insert_policy(policy);
        }
    }
    Ok(PreparedInsertDescription {
        query,
        assignments,
        bindings,
    })
}

fn check_columns(
    command: &crate::dml::insert::command::InsertCommand,
    table: &crate::backend::ResolvedTable,
) -> Result<(), crate::dml::error::DmlExecutionError> {
    use crate::dml::error::DmlExecutionError;
    use novarocks_sql::analyze_error::AnalyzeError;
    let mut seen = std::collections::HashSet::new();
    for (name, &span) in command.columns.iter().zip(&command.column_spans) {
        if !table
            .columns
            .iter()
            .any(|column| column.name.eq_ignore_ascii_case(name))
        {
            return Err(DmlExecutionError::Analyze(AnalyzeError::unknown_column(
                format!("INSERT target has no column '{name}'"),
                span,
            )));
        }
        if !seen.insert(novarocks_catalog_types::naming::normalize_identifier(name)?) {
            return Err(DmlExecutionError::Analyze(
                AnalyzeError::duplicate_column_name(
                    format!("Duplicate INSERT column '{name}'"),
                    span,
                ),
            ));
        }
    }
    Ok(())
}

struct InsertTarget {
    target: novarocks_catalog::resolver::ResolvedTableTarget,
    pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    bindings: Arc<crate::planning::WriteBindings>,
}

// As for reads, a pin retains the actual runtime. The name binding also
// prevents a policy or a later source lookup from switching generations.
fn resolve_insert_target(
    kernel: &crate::kernel::DmlExecutionKernel,
    parts: Vec<String>,
    catalog: Option<&str>,
    database: &str,
) -> Result<InsertTarget, novarocks_catalog::resolver::TargetResolutionError> {
    let bindings = Arc::new(crate::planning::WriteBindings::try_new()?);
    let (target, pin) = novarocks_catalog::resolver::bind_write_target(
        kernel,
        &novarocks_sql::semantic::ObjectName { parts },
        catalog,
        database,
        &bindings,
        |name| {
            novarocks_catalog::connector::acquire_metadata_planning_pin(
                kernel.connector_control().as_ref(),
                name,
            )
        },
    )?;
    Ok(InsertTarget {
        target,
        pin,
        bindings,
    })
}

struct PreparationInput {
    bindings: Arc<crate::planning::WriteBindings>,
    kernel: crate::kernel::DmlExecutionKernel,
    command: Arc<crate::dml::insert::command::InsertCommand>,
    target: novarocks_catalog::resolver::ResolvedTableTarget,
    reference: String,
    context: ConnectorRequestContext,
    execution: novarocks_query::admitted_query_context::QueryExecutionContext,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    begin_receiving: Arc<WriteBeginReceiving>,
}
pub fn prepare(
    kernel: crate::kernel::DmlExecutionKernel,
    input: InsertStatementInput,
) -> Result<Box<dyn GovernedStatementAction>, novarocks_catalog::resolver::TargetResolutionError> {
    let root_capacity = input
        .context
        .execution()
        .result_capacity()
        .ok_or_else(|| "INSERT has no original Root result capacity".to_owned())?;
    let root = root_capacity.root_scope().clone();
    let command = input.command;
    let name = command.target.clone();
    let reference = match input.reference {
        crate::dml::insert::InsertTargetRef::Main => "main".to_owned(),
        crate::dml::insert::InsertTargetRef::Branch(name) => name,
    };
    let InsertTarget {
        target,
        pin: planning_pin,
        bindings,
    } = resolve_insert_target(
        &kernel,
        name.parts,
        input.context.session().current_catalog(),
        input.context.session().current_database(),
    )?;
    let stack = kernel
        .connector_control_host()
        .acquire_exact_write_stack(planning_pin.control_runtime_id())
        .map_err(|e| e.to_string())?;
    let profile = stack.session().io_profile().map_err(|e| e.to_string())?;
    drop(stack);
    // Use the existing Connector profile for this source metadata backing.
    // Retained payload and Root admission keep their original owners.
    let source_bytes = profile.geometry().metadata_bytes().get();
    let io =
        MetadataIoAdmission::new(root.clone(), profile, source_bytes).map_err(|e| e.to_string())?;
    let initial = InitialComputationReservation::new(
        input
            .launcher
            .reserve_identity()
            .map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    let credentials = initial.credentials();
    let context = initial
        .connector_request_context(
            kernel.connector_request_context_for_execution(
                Some(&input.query_options),
                input.context.execution(),
            )?,
            #[cfg(novarocks_dev_controls)]
            input.context.execution().test_statement_nomination(),
        )
        .map_err(|e| e.to_string())?
        .with_io_admission(io.clone());
    #[cfg(novarocks_dev_controls)]
    if let Some(hold) = input
        .observation
        .as_ref()
        .and_then(|handle| handle.selected_work_hold())
    {
        context.request_scope_extension_or_insert_with(|| hold);
    }
    let session_receiving = Arc::new(Mutex::new(None));
    let begin_receiving = WriteBeginReceiving::for_statement(
        Arc::clone(&session_receiving),
        Arc::clone(input.context.execution().session_property_inputs()),
    );
    let publication_id =
        novarocks_connector_types::LakePublicationId::try_from_uuid(uuid::Uuid::now_v7())
            .expect("a freshly generated UUIDv7 is a valid lake publication ID");
    let attempt = DmlPublicationAttempt::new(
        publication_id,
        novarocks_connector_types::LakePublicationFamily::Write,
        novarocks_connector_types::LakePublicationTarget::try_new(
            target.catalog.clone(),
            target.namespace.clone(),
            Some(target.table.clone()),
            (reference != "main").then(|| reference.clone()),
        )
        .map_err(|e| e.to_string())?,
        None,
    );
    let original = Arc::new(PreparationInput {
        kernel: kernel.clone(),
        command: Arc::new(command),
        target,
        reference,
        context: context.clone(),
        execution: input.context.execution().clone(),
        planning_pin,
        bindings,
        begin_receiving: Arc::clone(&begin_receiving),
    });
    Ok(write_action::prepare::<InsertFamily>(WriteStatementStart {
        kernel,
        root,
        io,
        initial,
        credentials,
        input: original,
        context,
        session_receiving,
        begin_receiving,
        sql: input.sql,
        query_options: input.query_options,
        attempt,
        workers: Arc::clone(input.context.execution().workers()),
        launcher: input.launcher,
        #[cfg(novarocks_dev_controls)]
        observation: input.observation,
    }))
}
