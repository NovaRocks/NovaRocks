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

//! Catalog procedures on the original statement's command path.
use super::{CommandEntry, CoordinatorQuerySession};
use crate::{
    service::statement_session::{
        RoutedExecutionError, StatementResult, TypedCommandWorker, execute_synchronous_stage,
        internal_error, product_command_service_error,
    },
    session_error::QueryServiceError,
    sql::{
        catalog_call::{bind_connector_procedure, registered_procedure, system_procedure},
        trino_admission::procedure_not_registered,
    },
};
use novarocks_connector_types::CatalogName;
use novarocks_sql::compiler::SqlCompileControl;
use novarocks_sql_parser::ast;
use std::sync::Arc;

impl CoordinatorQuerySession {
    pub(super) async fn execute_catalog_procedure(
        &self,
        source: Arc<str>,
        call: ast::TrinoCall,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        let CommandEntry {
            mut statement,
            input,
        } = entry;
        let Some((catalog, name)) =
            system_procedure(&call.name, input.request.session().current_catalog(), None)
        else {
            return Ok(self.governed_typed_error(procedure_not_registered(&call.name), statement));
        };
        let Ok(catalog) = CatalogName::try_from_canonical(&catalog) else {
            return Ok(self.governed_typed_error(procedure_not_registered(&call.name), statement));
        };
        let pin = match self
            .service
            .product_command_router
            .catalog
            .acquire_procedure_binding(&catalog)
        {
            Ok(Some(pin)) => pin,
            Err(error) => {
                return Ok(
                    self.governed_typed_error(product_command_service_error(error), statement)
                );
            }
            Ok(None) => {
                return Ok(
                    self.governed_typed_error(procedure_not_registered(&call.name), statement)
                );
            }
        };
        let Some(routine) = registered_procedure(name, pin.binding().metadata().system_routines())
        else {
            return Ok(self.governed_typed_error(procedure_not_registered(&call.name), statement));
        };
        let procedure = name.to_ascii_lowercase();
        let Some(window) = input.command.result_window_alias() else {
            return Ok(self.governed_typed_error(
                internal_error("CALL has no command result window"),
                statement,
            ));
        };
        let context = self.service.query_compiler.property_cpu_context(
            input.request.session().current_database().to_owned(),
            input.request.execution().sql_semantics().clone(),
            self.service.required_constant_interpreter.clone(),
            SqlCompileControl::new(
                input.deadline,
                crate::preparation::planning::sql_cancellation_observation(
                    input.cancellation.clone(),
                ),
            ),
            input.command.scope().clone(),
            window.clone(),
        );
        let parameters = input.request.execution().prepared_parameters().cloned();
        let start = statement.command_start();
        let root = statement
            .take_execution_owner()
            .expect("original procedure owner");
        let executor = self.service.dispatch_executor.clone();
        let cancellation = input.cancellation.clone();
        let access = self.access.clone();
        let worker: TypedCommandWorker = Box::pin(async move {
            let check = novarocks_access_control::CatalogAction::ExecuteProcedure {
                schema: "system".into(),
                procedure,
            };
            let allowed = tokio::select! {
                biased;
                reason=cancellation.cancelled()=>Err(crate::session_outcome::cancellation_error(reason)),
                r=access.check_catalog(catalog.as_str(),check)=>r.map_err(QueryServiceError::from),
            };
            if let Err(e) = allowed {
                return Ok((Err(RoutedExecutionError::Application(e)), root));
            }
            let (prepared, root, _window) = execute_synchronous_stage(
                executor,
                cancellation.clone(),
                root,
                Some(window),
                Some(start),
                move || {
                    bind_connector_procedure(
                        &source,
                        call,
                        routine,
                        &mut context.constant_port_with_parameters(parameters.as_deref()),
                        &context.control,
                    )
                    .map_err(RoutedExecutionError::Application)
                },
            )
            .await?;
            let procedure = match prepared {
                Ok(procedure) => procedure,
                Err(e) => return Ok((Err(e), root)),
            };
            let result = tokio::select! {
                biased;
                reason=cancellation.cancelled()=>Err(crate::session_outcome::cancellation_error(reason)),
                r=pin.binding().metadata().run_procedure(procedure,input.command.connector_context())=>r.map_err(|error|
                    QueryServiceError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(error))
                ),
            };
            Ok((
                result
                    .map(|()| StatementResult::Ok)
                    .map_err(RoutedExecutionError::Application),
                root,
            ))
        });
        self.finish_command_worker(statement, input.cancellation, worker)
            .await
    }
}
