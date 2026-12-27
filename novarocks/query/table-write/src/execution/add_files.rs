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

//! Transitional reverse port for coordinator-owned `ALTER TABLE … ADD FILES`.
//!
//! The opaque prepared handle owns the one exact-generation
//! [`DataMutationSession`]. In particular, it keeps the original connector
//! request context and lease alive for one same-statement, read-only
//! adjudication. This module intentionally exposes only connector-neutral
//! stack facts, never a catalog client, table handle, or private manifest.

use std::any::Any;
use std::sync::{Arc, Mutex};

use novarocks_connector_api::connector::{
    ConnectorMutationFailure, ConnectorMutationFailureKind, ConnectorPayloadRetentionGuard,
    ExternalMutationEffect, ExternalMutationFinalization,
};
use novarocks_connector_types::{ConnectorAddFilesFormat, ConnectorAddFilesRecursion};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId};
use novarocks_failure_types::{
    BoundedDetail, FailureProjection, SharedFailureCause, connector_reason,
};

use crate::data_mutation::{
    CompletedDataMutation, DataMutationIntent, DataMutationSendState, DataMutationSession,
    KnownUncommittedDataMutation, ResolvedDataMutation,
};
use crate::kernel::DmlExecutionKernel;
use novarocks_execution_types::query_options::QueryOptions;
use novarocks_query::admitted_query_context::QueryExecutionContext;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AddFilesArguments {
    pub location: Option<Arc<str>>,
    pub format: Option<ConnectorAddFilesFormat>,
    pub recursion: ConnectorAddFilesRecursion,
}

/// Lowered table and source location from TABLE EXECUTE argument binding.
///
/// Table resolution remains a coordinator concern; this command deliberately
/// carries no parser-private AST or raw SQL source.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AddFilesCommand {
    pub table_parts: Vec<String>,
    pub arguments: AddFilesArguments,
}

pub struct ResolvedAddFiles {
    pub target: novarocks_catalog::resolver::ResolvedTableTarget,
    pub planning: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    pub arguments: AddFilesArguments,
}

pub struct PlanAddFilesRequest {
    pub command: AddFilesCommand,
    pub retained: Option<(
        novarocks_catalog::resolver::ResolvedTableTarget,
        novarocks_connector_api::connector::ConnectorControlPlanningPin,
    )>,
    pub mutation_operation_id: [u8; 16],
    pub query_options: Option<QueryOptions>,
    /// This is the immutable execution context admitted by the coordinator. The
    /// engine derives the connector context from it once and never recaptures
    /// deadline, cancellation, topology, or optimizer settings.
    pub execution: QueryExecutionContext,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AddFilesFailure {
    cause: SharedFailureCause,
    interrupted: bool,
}

impl AddFilesFailure {
    pub fn from_connector(error: ConnectorError) -> Self {
        let detail = authored_procedure_detail(&error).map(BoundedDetail::truncating);
        let interrupted = error.kind() == ConnectorErrorKind::Interrupted;
        let cause = match detail {
            Some(detail) => SharedFailureCause::from_bounded_detail(error, detail),
            None => SharedFailureCause::new(error),
        };
        Self { cause, interrupted }
    }

    pub fn into_service(self) -> novarocks_query::session_error::QueryServiceError {
        let control = self
            .interrupted
            .then(|| novarocks_scalar_types::CompileControlError::Source(self.cause.clone()));
        novarocks_query::session_error::QueryServiceError::from_failure_cause(self.cause)
            .with_compile_control(control)
    }
}

fn authored_procedure_detail(error: &ConnectorError) -> Option<&str> {
    use connector_reason::*;
    // These reasons carry connector-authored procedure diagnostics. For other
    // connector errors require the producer's explicit public projection.
    match error.failure_fact().reason() {
        ADD_FILES_DISABLED
        | PROCEDURE_ARGUMENT_INVALID
        | LOCATION_NOT_FOUND
        | SOURCE_TYPE_MISMATCH
        | NOT_NULL_VIOLATION
        | ICEBERG_COMMIT_ERROR
        | ICEBERG_COMMIT_STATE_UNKNOWN
        | COMMIT_TRANSACTION_CONFLICT => Some(
            error
                .public_failure_detail()
                .unwrap_or_else(|| error.message()),
        ),
        _ => error.public_failure_detail(),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AddFilesSendState {
    ConfirmedNotSent,
    PossiblySent,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AddFilesPlanError {
    KnownUncommitted(AddFilesFailure),
    ContractFailure {
        failure: AddFilesFailure,
        send_state: AddFilesSendState,
    },
}

/// Target of the statement publication attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AddFilesPlanFacts {
    pub catalog: String,
    pub namespace: String,
    pub table: String,
}

pub trait AddFilesPrepared: Send + Sync {
    fn as_any(&self) -> &dyn Any;
}

pub struct PreparedAddFiles {
    pub facts: AddFilesPlanFacts,
    pub handle: Arc<dyn AddFilesPrepared>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AddFilesEffect {
    Applied,
    NoOp,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AddFilesFinalization {
    Complete,
    Failed(AddFilesFailure),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AddFilesOutcome {
    KnownCommitted {
        effect: AddFilesEffect,
        file_count: u32,
        finalization: AddFilesFinalization,
    },
    KnownUncommitted {
        failure: AddFilesFailure,
    },
    CommitUnknown {
        failure: AddFilesFailure,
    },
    ContractFailure {
        failure: AddFilesFailure,
        send_state: AddFilesSendState,
    },
}

/// One-to-one core capability used only by the coordinator ADD FILES owner.
/// It is deliberately statement-specific rather than a generic DML SPI.
pub trait AddFilesEngine: Send + Sync {
    fn plan_add_files(
        &self,
        request: PlanAddFilesRequest,
    ) -> Result<PreparedAddFiles, AddFilesPlanError>;

    fn execute_add_files(
        &self,
        prepared: &dyn AddFilesPrepared,
        byte_author: ConnectorPayloadRetentionGuard,
    ) -> AddFilesOutcome;

    fn adjudicate_add_files(&self, prepared: &dyn AddFilesPrepared) -> AddFilesOutcome;
}

struct CorePreparedAddFiles {
    session: Mutex<DataMutationSession>,
}

impl AddFilesPrepared for CorePreparedAddFiles {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl AddFilesEngine for DmlExecutionKernel {
    fn plan_add_files(
        &self,
        request: PlanAddFilesRequest,
    ) -> Result<PreparedAddFiles, AddFilesPlanError> {
        let (target, planning) = request.retained.ok_or_else(|| {
            plan_connector_failure(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "ADD FILES has no retained table procedure binding",
            ))
        })?;
        if target.connector_name.as_str() != "iceberg" {
            return Err(plan_string_failure(format!(
                "ADD FILES only supports iceberg tables: {}.{}",
                target.namespace, target.table
            )));
        }
        let descriptor = planning.binding().descriptor();
        if descriptor.catalog_name.as_str() != target.catalog
            || descriptor.connector_name != target.connector_name
        {
            return Err(plan_connector_failure(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "ADD FILES target differs from its retained binding",
            )));
        }
        let connector_context = self
            .connector_request_context_for_execution(
                request.query_options.as_ref(),
                &request.execution,
            )
            .map_err(plan_string_failure)?;
        self.protection()
            .check_target(
                &planning,
                &target,
                crate::protection::WriteMutation::Insert,
                connector_context.clone(),
            )
            .map_err(plan_string_failure)?;
        let catalog_name = descriptor.catalog_name.clone();
        let table = novarocks_connector_types::ConnectorTableIdentity {
            catalog_name: catalog_name.clone(),
            namespace: target.namespace.clone().into(),
            table: target.table.clone().into(),
        };
        let operation = ConnectorMutationOperationId::from_bytes(request.mutation_operation_id);
        let arguments = request.command.arguments;
        let intent = DataMutationIntent::register_existing_files(
            arguments.location,
            arguments.format,
            arguments.recursion,
        );
        let lease = self
            .connector_control()
            .acquire_exact_data_mutation(planning.control_runtime_id())
            .map_err(plan_connector_failure)?;
        let session = DataMutationSession::plan_on_session(
            lease,
            operation,
            table,
            intent,
            connector_context,
        )
        .map_err(project_plan_error)?;
        let facts = AddFilesPlanFacts {
            catalog: target.catalog,
            namespace: target.namespace,
            table: target.table,
        };
        Ok(PreparedAddFiles {
            facts,
            handle: Arc::new(CorePreparedAddFiles {
                session: Mutex::new(session),
            }),
        })
    }

    fn execute_add_files(
        &self,
        prepared: &dyn AddFilesPrepared,
        byte_author: ConnectorPayloadRetentionGuard,
    ) -> AddFilesOutcome {
        let prepared = match downcast_prepared(prepared) {
            Ok(prepared) => prepared,
            Err(outcome) => return outcome,
        };
        let mut session = match prepared.session.lock() {
            Ok(session) => session,
            Err(_) => return poisoned_session(),
        };
        project_outcome(session.execute_registration_once(byte_author))
    }

    fn adjudicate_add_files(&self, prepared: &dyn AddFilesPrepared) -> AddFilesOutcome {
        let prepared = match downcast_prepared(prepared) {
            Ok(prepared) => prepared,
            Err(outcome) => return outcome,
        };
        let mut session = match prepared.session.lock() {
            Ok(session) => session,
            Err(_) => return poisoned_session(),
        };
        project_outcome(session.adjudicate_once())
    }
}

fn downcast_prepared(
    prepared: &dyn AddFilesPrepared,
) -> Result<&CorePreparedAddFiles, AddFilesOutcome> {
    prepared
        .as_any()
        .downcast_ref::<CorePreparedAddFiles>()
        .ok_or_else(|| {
            contract_outcome(
                ConnectorErrorKind::InvalidRequest,
                "foreign ADD FILES prepared handle",
                AddFilesSendState::ConfirmedNotSent,
            )
        })
}

fn poisoned_session() -> AddFilesOutcome {
    contract_outcome(
        ConnectorErrorKind::Internal,
        "ADD FILES prepared session lock is poisoned",
        AddFilesSendState::ConfirmedNotSent,
    )
}

fn plan_string_failure(message: String) -> AddFilesPlanError {
    plan_connector_failure(ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        message,
    ))
}

fn plan_connector_failure(error: ConnectorError) -> AddFilesPlanError {
    AddFilesPlanError::KnownUncommitted(AddFilesFailure::from_connector(error))
}

fn project_plan_error(outcome: ResolvedDataMutation) -> AddFilesPlanError {
    match outcome {
        ResolvedDataMutation::KnownUncommitted { failure, cleanup } => {
            AddFilesPlanError::KnownUncommitted(project_uncommitted(failure, cleanup))
        }
        ResolvedDataMutation::ContractFailure { error, send_state } => {
            AddFilesPlanError::ContractFailure {
                failure: AddFilesFailure::from_connector(error),
                send_state: project_send_state(send_state),
            }
        }
        ResolvedDataMutation::KnownCommitted(_) | ResolvedDataMutation::CommitUnknown { .. } => {
            AddFilesPlanError::ContractFailure {
                failure: AddFilesFailure::from_connector(ConnectorError::new(
                    ConnectorErrorKind::Internal,
                    "ADD FILES planning returned a post-send outcome",
                )),
                send_state: AddFilesSendState::ConfirmedNotSent,
            }
        }
    }
}

fn project_outcome(outcome: ResolvedDataMutation) -> AddFilesOutcome {
    match outcome {
        ResolvedDataMutation::KnownCommitted(completed) => project_committed(*completed),
        ResolvedDataMutation::KnownUncommitted { failure, cleanup } => {
            AddFilesOutcome::KnownUncommitted {
                failure: project_uncommitted(failure, cleanup),
            }
        }
        ResolvedDataMutation::CommitUnknown { failure } => AddFilesOutcome::CommitUnknown {
            failure: project_mutation_failure(failure),
        },
        ResolvedDataMutation::ContractFailure { error, send_state } => {
            AddFilesOutcome::ContractFailure {
                failure: AddFilesFailure::from_connector(error),
                send_state: project_send_state(send_state),
            }
        }
    }
}

fn project_committed(completed: CompletedDataMutation) -> AddFilesOutcome {
    AddFilesOutcome::KnownCommitted {
        effect: match completed.effect {
            ExternalMutationEffect::Applied => AddFilesEffect::Applied,
            ExternalMutationEffect::NoOp => AddFilesEffect::NoOp,
        },
        file_count: completed.receipt.summary().file_count(),
        finalization: match completed.finalization {
            ExternalMutationFinalization::Complete => AddFilesFinalization::Complete,
            ExternalMutationFinalization::Failed(failure) => {
                AddFilesFinalization::Failed(project_mutation_failure(failure))
            }
        },
    }
}

fn project_uncommitted(
    failure: KnownUncommittedDataMutation,
    cleanup: novarocks_connector_api::connector::ExternalMutationFinalization,
) -> AddFilesFailure {
    if let ExternalMutationFinalization::Failed(error) = cleanup {
        tracing::warn!(%error, "uncommitted ADD FILES retains incomplete cleanup");
    }
    match failure {
        KnownUncommittedDataMutation::Planning(error) => AddFilesFailure::from_connector(error),
        KnownUncommittedDataMutation::Connector(failure) => project_mutation_failure(failure),
    }
}

fn project_mutation_failure(failure: ConnectorMutationFailure) -> AddFilesFailure {
    let interrupted = failure.kind() == ConnectorMutationFailureKind::Interrupted;
    let detail = failure
        .connector_source()
        .and_then(authored_procedure_detail)
        .map(BoundedDetail::truncating);
    let cause = match detail {
        Some(detail) => SharedFailureCause::from_bounded_detail(failure, detail),
        None => SharedFailureCause::new(failure),
    };
    AddFilesFailure { cause, interrupted }
}

fn project_send_state(send_state: DataMutationSendState) -> AddFilesSendState {
    match send_state {
        DataMutationSendState::ConfirmedNotSent => AddFilesSendState::ConfirmedNotSent,
        DataMutationSendState::PossiblySent => AddFilesSendState::PossiblySent,
    }
}

fn contract_outcome(
    kind: ConnectorErrorKind,
    message: impl Into<String>,
    send_state: AddFilesSendState,
) -> AddFilesOutcome {
    AddFilesOutcome::ContractFailure {
        failure: AddFilesFailure::from_connector(ConnectorError::new(kind, message)),
        send_state,
    }
}

#[cfg(test)]
mod tests {
    use novarocks_connector_types::{
        CatalogConnectorBinding, CatalogName, ConnectorName, LocalConnectorBindingEpoch,
    };
    use novarocks_connector_types::{
        ConnectorDataMutationPlanSummary, ConnectorDataMutationReceipt,
    };

    use super::*;

    #[test]
    fn reverse_port_is_object_safe() {
        fn accepts_object_safe_port(_: &dyn AddFilesEngine) {}
        let _ = accepts_object_safe_port;
    }

    #[test]
    fn planning_contract_failure_precedes_send() {
        let error = project_plan_error(ResolvedDataMutation::ContractFailure {
            error: ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "ADD FILES plan identity mismatch",
            ),
            send_state: DataMutationSendState::ConfirmedNotSent,
        });
        assert!(matches!(
            error,
            AddFilesPlanError::ContractFailure {
                send_state: AddFilesSendState::ConfirmedNotSent,
                ..
            }
        ));
    }

    #[test]
    fn finalization_failure_preserves_known_committed_external_truth() {
        let receipt = ConnectorDataMutationReceipt::try_new(
            CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").expect("connector"),
                catalog_name: CatalogName::parse("catalog").expect("instance"),
            },
            LocalConnectorBindingEpoch::from_bytes([1; 16]),
            ConnectorMutationOperationId::from_bytes([2; 16]),
            novarocks_connector_types::REGISTER_EXISTING_FILES_KIND,
            [3; 32],
            [4; 32],
            [5; 32],
            ConnectorDataMutationPlanSummary::new(7, 11, 13),
        )
        .expect("receipt");
        let outcome = project_committed(CompletedDataMutation {
            cleanup: ExternalMutationFinalization::Complete,
            effect: ExternalMutationEffect::Applied,
            receipt,
            finalization: ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
                ConnectorMutationFailureKind::Internal,
                "generic cache finalization failed",
            )),
        });
        assert!(matches!(
            outcome,
            AddFilesOutcome::KnownCommitted {
                file_count: 7,
                finalization: AddFilesFinalization::Failed(_),
                ..
            }
        ));
    }
}

pub fn project_arguments(
    bound: novarocks_query::sql::table_procedure::BoundTableProcedure<'_>,
) -> Result<AddFilesArguments, novarocks_query::session_error::QueryServiceError> {
    use novarocks_connector_types::DdlPropertyValue;
    use novarocks_query::sql::{
        table_operation::declaration_mismatch as invariant,
        table_procedure::{BoundProcedureArgument, BoundProcedureValue},
    };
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
            (_, BoundProcedureArgument::Omitted | BoundProcedureArgument::ExplicitDefault(_)) => {}
            _ => return Err(invariant()),
        }
    }
    Ok(arguments)
}

/// The result window must be reserved before sending a file registration.
pub struct AddFilesReport(novarocks_query::metric_rows::PreparedMetricRows);
impl AddFilesReport {
    pub fn prepare(
        producer: novarocks_query::api::LocalResultProducer,
    ) -> Result<Self, novarocks_query::session_error::QueryServiceError> {
        use novarocks_query::metric_rows::{MetricLayout, PreparedMetricRows};
        PreparedMetricRows::prepare(producer, &["added_data_files"], MetricLayout::NullableUnset)
            .map(Self)
    }
    pub fn finish(
        mut self,
        count: u32,
    ) -> Result<
        novarocks_query::api::OwnedLocalResult,
        novarocks_query::session_error::QueryServiceError,
    > {
        let (values, validity) = self.0.values();
        values[0] = i64::from(count);
        validity.expect("prepared ADD FILES bitmap")[0] = 1;
        self.0.finish()
    }
}
#[test]
fn add_files_returns_trino_metric_name_and_bigint_count() {
    use novarocks_query::api::{LocalColumnKind, LocalResultProducer};
    for count in [0, 2] {
        use novarocks_query::cancellation::deadlines::StatementService;
        use novarocks_query_admission::AdmissionConfig;
        use novarocks_query_results::ResultWindowClass;
        use novarocks_result_types::ClientPresentationFamily;

        let control =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();

        control.admission.open();
        let (root, grant) = control.test_window(ResultWindowClass::Local);
        let window = grant.retain_alias();
        let producer = LocalResultProducer::try_new_with_error(
            &root.statement.clone(),
            window.clone(),
            ClientPresentationFamily::TrinoJson(Default::default()),
        )
        .unwrap();

        {
            let result = AddFilesReport::prepare(producer)
                .unwrap()
                .finish(count)
                .unwrap();
            assert_eq!(result.row_count(), 1);
            assert_eq!(
                result
                    .columns()
                    .map(|c| (c.name, c.kind, c.nullable))
                    .collect::<Vec<_>>(),
                [
                    ("metric_name", LocalColumnKind::Utf8, false),
                    ("metric_value", LocalColumnKind::Int64, true)
                ]
            );
            let mut cursor = result.into_cursor();
            let mut output = [0; 256];
            let turn = cursor.step(&mut output).unwrap();
            let row = format!(r#"["added_data_files",{count}]"#);
            assert_eq!(turn.completed_rows, 1);
            assert_eq!(
                &output[..turn.emitted_bytes],
                &[&(row.len() as u32).to_le_bytes()[..], row.as_bytes()].concat()
            );
        }
        assert_eq!(window.retained_payload_bytes(), 0);
        drop((grant, window));
        root.statement.settle();
    }
}
