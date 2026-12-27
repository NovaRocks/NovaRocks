// SPDX-License-Identifier: Apache-2.0

use super::{CommandEntry, CoordinatorQuerySession};
use crate::query::{
    RoutedExecutionError, StatementResult, TypedCommandWorker, execute_synchronous_stage,
    internal_error,
};
use novarocks_query::{
    query_control::{ClientQueryTime, KillClientQueryError, ManagementCancellationRequest},
    session_error::QueryServiceError,
    sql::kill_query::{KillQueryCall, control_error},
};
use novarocks_sql::compiler::SqlCompileControl;
use std::sync::Arc;

impl CoordinatorQuerySession {
    pub(super) async fn execute_kill_query(
        &self,
        source: Arc<str>,
        call: Box<KillQueryCall>,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        let CommandEntry {
            mut statement,
            input,
        } = entry;
        let Some(window) = input.command.result_window_alias() else {
            return Ok(self.governed_typed_error(
                internal_error("kill_query has no original command result window"),
                statement,
            ));
        };
        let context = self.service.query_compiler.property_cpu_context(
            input.request.session().current_database().to_owned(),
            input.request.execution().sql_semantics().clone(),
            self.service.required_constant_interpreter.clone(),
            SqlCompileControl::new(
                input.deadline,
                novarocks_query::preparation::planning::sql_cancellation_observation(
                    input.cancellation.clone(),
                ),
            ),
            input.command.scope().clone(),
            window.clone(),
        );
        let token = statement.token();
        let root = statement
            .take_execution_owner()
            .expect("original kill_query command owns its Work");
        let control = self.service.query_control.clone();
        let parameters = input.request.execution().prepared_parameters().cloned();
        let timing = statement.take_control_timing();
        let executor = self.service.dispatch_executor.clone();
        let cancellation = input.cancellation.clone();
        let access = self.access.clone();
        let worker: TypedCommandWorker = Box::pin(async move {
            // Both authorization waits are outside the dispatch worker and
            // independently interruptible by the original statement.
            let procedure = novarocks_access_control::CatalogAction::ExecuteProcedure {
                schema: "runtime".into(),
                procedure: "kill_query".into(),
            };
            let allowed = tokio::select! {
                biased;
                reason = cancellation.cancelled() => Err(novarocks_query::session_outcome::cancellation_error(reason)),
                allowed = access.check_catalog("system", procedure) => allowed.map_err(QueryServiceError::from),
            };
            if let Err(error) = allowed {
                return Ok((Err(RoutedExecutionError::Application(error)), root));
            }
            let (prepared, root, window) = execute_synchronous_stage(
                executor.clone(),
                cancellation.clone(),
                root,
                Some(window),
                timing,
                move || {
                    call.evaluate(
                        &source,
                        &mut context.constant_port_with_parameters(parameters.as_deref()),
                    )
                    .map_err(RoutedExecutionError::Application)
                },
            )
            .await?;
            let arguments = match prepared {
                Ok(arguments) => arguments,
                Err(error) => return Ok((Err(error), root)),
            };
            let (query_id, message) = match arguments.borrow() {
                Ok(values) => values,
                Err(error) => return Ok((Err(RoutedExecutionError::Application(error)), root)),
            };
            let request = ManagementCancellationRequest::SqlKill {
                requester: token.session(),
                message: message.map(Box::from),
            };
            let authorization = tokio::select! {
                biased;
                reason = cancellation.cancelled() => Err(novarocks_query::session_outcome::cancellation_error(reason)),
                result = control.authorize_query_cancellation(&access, query_id, request, ClientQueryTime::now()) => result.map_err(|error|control_error(error, query_id)),
            };
            let checked = match authorization {
                Ok(checked) => checked,
                Err(error) => return Ok((Err(RoutedExecutionError::Application(error)), root)),
            };
            execute_synchronous_stage(executor, cancellation, root, window, None, move || {
                let (query_id, _) = arguments
                    .borrow()
                    .map_err(RoutedExecutionError::Application)?;
                control
                    .cancel_authorized_query(checked, ClientQueryTime::now())
                    .and_then(|receipt| receipt.ok_or(KillClientQueryError::NotRunning))
                    .map_err(|error| {
                        RoutedExecutionError::Application(control_error(error, query_id))
                    })?;
                Ok(StatementResult::Ok)
            })
            .await
            .map(|(result, owner, _)| (result, owner))
        });
        self.finish_command_worker(statement, input.cancellation, worker)
            .await
    }
}
