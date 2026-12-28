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

//! Prepare writes on the table and catalog generation selected by this statement.
use crate::{
    actions::dml_result,
    dml::DmlService,
    execution::add_files::{AddFilesEngine, ResolvedAddFiles, project_arguments},
};
#[cfg(test)]
use novarocks_query::{
    cancellation::QueryCancellationReason,
    command_result::routed_execution_service_error,
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use novarocks_query::{
    cancellation::QueryCancellationView,
    command_result::{
        RoutedExecutionError, internal_error, local_command_producer, procedure_command_error,
    },
    protocol_delivery::QuerySessionOutput as StatementResult,
    service::{
        command_worker::{CommandWork, WorkerInput, execute_prepared_dml_statement},
        table_operation::{BoundCall, ProcedureResult, WriteProcedures},
    },
};
use std::sync::Arc;
pub struct TableWrites {
    pub dml: Arc<DmlService>,
    pub add_files: Arc<dyn AddFilesEngine>,
    #[cfg(novarocks_dev_controls)]
    pub delete: Arc<dyn crate::execution::delete::DeleteEngine>,
}
impl WriteProcedures for TableWrites {
    fn add_files(&self, call: BoundCall<'_>) -> ProcedureResult {
        let arguments = project_arguments(call.bound).map_err(procedure_command_error)?;
        let resolved = ResolvedAddFiles {
            target: call.selection.target,
            planning: call.selection.planning,
            arguments,
        };
        let dml = self.dml.clone();
        let engine = self.add_files.clone();
        Ok(Box::new(move |input| {
            let planner = Arc::clone(&dml);
            let prepare_engine = Arc::clone(&engine);
            let window = input
                .window
                .as_ref()
                .ok_or_else(|| internal_error("ADD FILES has no original result window"))?;
            let byte_author = crate::dml::add_files::registration_byte_author(window.clone());
            use crate::execution::add_files::AddFilesReport;

            let result_producer = local_command_producer(&input.request)?;
            Ok(CommandWork::Worker(Box::new(
                move |WorkerInput {
                          executor,
                          cancellation,
                          owner,
                          window,
                          timing,
                      }| {
                    let planning_cancellation = cancellation.clone();
                    let dispatch_cancellation = cancellation.clone();
                    Box::pin(execute_prepared_dml_statement(
                        executor,
                        cancellation,
                        owner,
                        window,
                        timing,
                        move || {
                            add_files_dml_result(
                                planner.prepare_resolved_add_files(
                                    prepare_engine.as_ref(),
                                    resolved,
                                    &input.request,
                                    Some(&input.options),
                                ),
                                &planning_cancellation,
                            )
                        },
                        move |prepared| {
                            let report = AddFilesReport::prepare(result_producer)
                                .map_err(RoutedExecutionError::Application)?;
                            let count = add_files_dml_result(
                                dml.execute_prepared_add_files(
                                    engine.as_ref(),
                                    prepared,
                                    byte_author,
                                ),
                                &dispatch_cancellation,
                            )?;
                            let effect =
                    novarocks_query::api::StatementExternalEffectDisposition::KnownCommitted;
                            report
                                .finish(count)
                                .map(|result| StatementResult::Local(result, Some(effect)))
                                .map_err(|error| {
                                    RoutedExecutionError::Application(
                                        error.attach_external_effect_disposition(effect),
                                    )
                                })
                        },
                    ))
                },
            )))
        }))
    }
    #[cfg(novarocks_dev_controls)]
    fn equality_delete(&self, call: BoundCall<'_>) -> ProcedureResult {
        use crate::execution::delete::{
            DeleteStatementInput, OwnedDeleteStatement, ResolvedEqualityDeleteTarget,
            equality::PreparedEqualityDelete,
        };
        let statement = PreparedEqualityDelete::from_bound(
            call.source,
            call.statement,
            call.bound,
            call.control,
        )
        .map_err(procedure_command_error)?;
        let prepared = OwnedDeleteStatement::TrinoEquality {
            statement,
            resolved: ResolvedEqualityDeleteTarget {
                target: call.selection.target,
                planning: call.selection.planning,
            },
        };
        let sql = call.source.to_owned();
        let delete = self.delete.clone();
        let observation = call.observation;
        Ok(Box::new(move |input| {
            delete
                .prepare_statement_action(DeleteStatementInput {
                    statement: prepared,
                    sql,
                    context: input.request,
                    query_options: input.options,
                    launcher: input.launcher,
                    observation,
                })
                .map(CommandWork::Action)
                .map_err(|error| error.into_service())
        }))
    }
}
fn add_files_dml_result<T>(
    result: Result<T, crate::dml::DmlError>,
    cancellation: &QueryCancellationView,
) -> Result<T, RoutedExecutionError> {
    dml_result(result).map_err(|error| match error {
        RoutedExecutionError::Application(error) => {
            RoutedExecutionError::Application(error.reconcile_local_stop_observation(cancellation))
        }
        other => other,
    })
}

#[cfg(test)]
mod add_files_control_tests {
    use super::*;
    use novarocks_failure_types::SharedFailureCause;
    use novarocks_query::cancellation::QueryCancellationSource;
    use novarocks_query::statement_error::StatementError;
    use novarocks_query_admission::CancellationReason;

    #[test]
    fn add_files_stop_uses_the_original_accepted_deadline_and_retains_the_cause() {
        let cancellation = QueryCancellationSource::new();
        let cause =
            SharedFailureCause::new(StatementError::Cancelled(CancellationReason::Requested));
        let dml_error = || {
            crate::dml::DmlError::from_application(QueryServiceError::from_failure_cause(
                cause.clone(),
            ))
        };
        let observed = routed_execution_service_error(
            add_files_dml_result::<()>(Err(dml_error()), &cancellation.view()).unwrap_err(),
        );
        assert_ne!(observed.kind(), QueryServiceErrorKind::Timeout);
        let _ = cancellation.request(QueryCancellationReason::DeadlineExceeded { timeout_ms: 51 });
        let accepted = routed_execution_service_error(
            add_files_dml_result::<()>(Err(dml_error()), &cancellation.view()).unwrap_err(),
        );
        assert_eq!(accepted.kind(), QueryServiceErrorKind::Timeout);
        assert_eq!(accepted.failure_cause(), Some(&cause));
    }
}
