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

//! DELETE retains the original typed statement and signed Connector facts.

use super::write_action::{self, WriteCompletion, WriteStatementFamily, WriteStatementStart};
use super::*;
mod choice;
mod metadata_commit;
use crate::attempt::DmlPublicationAttempt;
use crate::compiler::PreparedDmlWriteAssembly;
use crate::execution::delete;
use crate::execution::delete::DeleteStatementInput;
use crate::execution::delete::OwnedDeleteStatement;
use crate::execution::delete::PreparedDeleteWrite;
use crate::planning::WriteSource;
use crate::write_session::WriteBeginReceiving;
use crate::write_target::ConnectorWriteTargetBinding;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_query::io_admission::MetadataIoAdmission;
use novarocks_query::logical_execution::InitialComputationReservation;
use novarocks_query::session_control::GovernedStatementAction;

struct DeleteFamily;

struct PreparedDelete {
    write: PreparedDeleteWrite,
    session: novarocks_query::request_session::RequestSessionContext,
}

impl WriteStatementFamily for DeleteFamily {
    type Input = PreparationInput;
    type Prepared = PreparedDelete;

    fn completion(input: &PreparationInput) -> WriteCompletion {
        completion_for_statement(&input.statement)
    }

    async fn prepare(
        input: Arc<PreparationInput>,
    ) -> Result<Arc<PreparedDelete>, crate::dml::error::DmlExecutionError> {
        crate::execution::delete::prepare_delete_write_async(
            &input.kernel,
            &input.statement,
            &input.target,
            &input.reference,
            input.planning_pin.clone(),
            input.retained_target.clone(),
            input.request.execution().clone(),
            &input.context,
            input.operation_id,
            Arc::clone(&input.begin_receiving),
        )
        .await
        .map(|write| {
            Arc::new(PreparedDelete {
                write,
                session: input.request.session().clone(),
            })
        })
    }
    async fn compile(
        prepared: Arc<PreparedDelete>,
        source: Arc<WriteSource>,
        options: QueryOptions,
    ) -> Result<PreparedDmlWriteAssembly, crate::dml::error::DmlExecutionError> {
        prepared
            .write
            .prepare_assembly_for_execution_async(&prepared.session, source.as_ref(), Some(options))
            .await
    }
}

fn completion_for_statement(statement: &OwnedDeleteStatement) -> WriteCompletion {
    match statement {
        OwnedDeleteStatement::Predicate(_) => WriteCompletion::Counted,
        #[cfg(novarocks_dev_controls)]
        OwnedDeleteStatement::TrinoEquality { .. } => WriteCompletion::Empty,
    }
}

struct PreparationInput {
    kernel: crate::kernel::DmlExecutionKernel,
    statement: OwnedDeleteStatement,
    target: novarocks_catalog::resolver::ResolvedTableTarget,
    reference: String,
    context: ConnectorRequestContext,
    request: novarocks_query::admitted_query_context::RequestContext,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    retained_target: Option<ConnectorWriteTargetBinding>,
    begin_receiving: Arc<WriteBeginReceiving>,
    operation_id: novarocks_connector_types::ConnectorWriteOperationId,
}
pub fn prepare(
    kernel: crate::kernel::DmlExecutionKernel,
    input: DeleteStatementInput,
) -> Result<Box<dyn GovernedStatementAction>, novarocks_catalog::resolver::TargetResolutionError> {
    let root_capacity = input
        .context
        .execution()
        .result_capacity()
        .ok_or_else(|| "DELETE has no original Root result capacity".to_owned())?;
    let root = root_capacity.root_scope().clone();
    let (target, reference, planning_pin) = match &input.statement {
        #[cfg(novarocks_dev_controls)]
        OwnedDeleteStatement::TrinoEquality { resolved, .. } => (
            resolved.target.clone(),
            "main".to_owned(),
            resolved.planning.clone(),
        ),
        original => {
            let (target, reference) = delete::resolve_target(
                &kernel,
                original,
                input.context.session().current_catalog(),
                input.context.session().current_database(),
            )?;
            let planning = novarocks_catalog::connector::acquire_metadata_planning_pin(
                kernel.connector_control().as_ref(),
                &target.catalog,
            )?;
            (target, reference, planning)
        }
    };
    if planning_pin
        .derive_write_lease()
        .map_err(|e| e.to_string())?
        .keyed_dml()
        .is_some()
    {
        use crate::execution::mutation::{MutationStatementInput, OwnedMutationStatement};
        use crate::execution::mutation_flow::PreparedUpdateStatement;
        let statement = match input.statement {
            OwnedDeleteStatement::Predicate(d) => d,
            #[cfg(novarocks_dev_controls)]
            OwnedDeleteStatement::TrinoEquality { .. } => {
                return Err("Equality file deletion requires file positions"
                    .to_owned()
                    .into());
            }
        };
        let statement = OwnedMutationStatement::Update(Box::new(PreparedUpdateStatement {
            delete: true,
            table: statement.target,
            alias: None,
            source: None,
            assignments: Vec::new(),
            selection: statement.selection.as_deref().cloned(),
        }));
        return super::mutation_action::prepare_bound(
            kernel,
            MutationStatementInput {
                statement,
                sql: input.sql,
                context: input.context,
                query_options: input.query_options,
                launcher: input.launcher,
                #[cfg(novarocks_dev_controls)]
                observation: input.observation,
            },
            target,
            reference,
            planning_pin,
        );
    }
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
    #[cfg(novarocks_dev_controls)]
    if matches!(&input.statement, OwnedDeleteStatement::TrinoEquality { .. }) {
        return prepare_row(kernel, input, target, reference, planning_pin, io, None);
    }
    let context = kernel
        .connector_request_context_for_execution(
            Some(&input.query_options),
            input.context.execution(),
        )?
        .with_io_admission(io.clone());
    #[cfg(novarocks_dev_controls)]
    if let Some(nomination) = input.context.execution().test_statement_nomination() {
        let installed = context.request_scope_extension_or_insert_with(|| (**nomination).clone());
        if installed.as_ref() != nomination.as_ref() {
            return Err("DELETE could not retain the original statement nomination"
                .to_owned()
                .into());
        }
    }
    let dispatcher = kernel.dispatch_executor()?.clone();
    Ok(choice::prepare(choice::ChoiceStart {
        kernel,
        dispatcher,
        input,
        target,
        reference,
        planning: planning_pin,
        io,
        context,
    }))
}

fn prepare_row(
    kernel: crate::kernel::DmlExecutionKernel,
    input: DeleteStatementInput,
    target: novarocks_catalog::resolver::ResolvedTableTarget,
    reference: String,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    io: Arc<MetadataIoAdmission>,
    retained_target: Option<ConnectorWriteTargetBinding>,
) -> Result<Box<dyn GovernedStatementAction>, novarocks_catalog::resolver::TargetResolutionError> {
    let root = input
        .context
        .execution()
        .result_capacity()
        .ok_or_else(|| "DELETE has no original Root result capacity".to_owned())?
        .root_scope()
        .clone();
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
        novarocks_connector_types::LakePublicationFamily::DataMutation,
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
        statement: input.statement,
        target,
        reference,
        context: context.clone(),
        request: input.context.clone(),
        planning_pin,
        retained_target,
        begin_receiving: Arc::clone(&begin_receiving),
        operation_id: novarocks_connector_types::ConnectorWriteOperationId::from(publication_id),
    });
    Ok(write_action::prepare::<DeleteFamily>(WriteStatementStart {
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

#[cfg(test)]
mod completion_tests {
    use super::*;
    #[test]
    fn predicate_delete_selects_counted_completion() {
        use novarocks_sql_parser::{ast::TrinoStatement, parser};
        let sql = "DELETE FROM t WHERE id = 2";
        let TrinoStatement::Delete(statement) = parser::parse_statement(sql).unwrap() else {
            panic!("expected DELETE");
        };
        let owned = crate::dml::prepare_trino_delete_shape(statement, sql).unwrap();
        assert_eq!(completion_for_statement(&owned), WriteCompletion::Counted);
    }
}
