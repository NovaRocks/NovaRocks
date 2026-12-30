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
        property_evaluation::{DdlPropertyConstantError, DdlPropertyConstantPort},
        trino_admission::procedure_not_registered,
    },
};
use novarocks_connector_api::connector::{ConnectorProcedure, ConnectorSystemRoutine as Routine};
use novarocks_connector_types::CatalogName;
use novarocks_sql::compiler::{RequiredConstantTarget, SqlCompileControl};
use novarocks_sql_parser::ast;
use std::sync::Arc;

fn resolve(name: &ast::ObjectName, current: Option<&str>) -> Option<(CatalogName, Routine)> {
    let (catalog, schema, procedure) = match name.parts.as_slice() {
        [schema, proc] => (current?, schema, proc),
        [catalog, schema, proc] => (catalog.value.as_str(), schema, proc),
        _ => return None,
    };
    if !schema.value.eq_ignore_ascii_case("system") {
        return None;
    }
    let routine = match procedure.value.to_ascii_lowercase().as_str() {
        "execute" => Routine::Execute,
        "flush_metadata_cache" => Routine::FlushMetadataCache,
        _ => return None,
    };
    Some((
        CatalogName::try_from_canonical(&catalog.to_lowercase()).ok()?,
        routine,
    ))
}
fn arguments(
    source: &str,
    call: &ast::TrinoCall,
    routine: Routine,
    port: &mut impl DdlPropertyConstantPort,
) -> Result<Option<String>, QueryServiceError> {
    let invalid = |message: &str| {
        QueryServiceError::from_user_error(
            novarocks_sql::analyze_error::AnalyzeError::invalid_argument(message, call.span)
                .to_user_error(Some(source)),
        )
    };
    match (routine, call.arguments.as_slice()) {
        (Routine::FlushMetadataCache, []) => Ok(None),
        (Routine::Execute, [arg]) => {
            if let Some(name) = &arg.name
                && !(if name.quoted {
                    name.value == "QUERY"
                } else {
                    name.value.eq_ignore_ascii_case("QUERY")
                })
            {
                return Err(invalid("Unknown procedure argument, expected QUERY"));
            }
            let text = port
                .evaluate(&arg.value, RequiredConstantTarget::Varchar)
                .map_err(|e| match e {
                    DdlPropertyConstantError::InvalidValue { cause: None, .. } => {
                        invalid("Procedure QUERY must be a constant VARCHAR")
                    }
                    DdlPropertyConstantError::InvalidValue {
                        cause: Some(cause), ..
                    } => QueryServiceError::from_failure_cause(cause),
                    DdlPropertyConstantError::Failure(e) => e,
                })?;
            let text = text
                .try_utf8()
                .map_err(|_| invalid("Procedure QUERY must be VARCHAR"))?
                .ok_or_else(|| invalid("Procedure QUERY cannot be null"))?;
            Ok(Some(text.to_owned()))
        }
        (Routine::Execute, _) => Err(invalid(
            "Procedure execute requires exactly one QUERY argument",
        )),
        (Routine::FlushMetadataCache, _) => {
            Err(invalid("Procedure flush_metadata_cache takes no arguments"))
        }
        _ => Err(procedure_not_registered(&call.name)),
    }
}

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
        let Some((catalog, routine)) =
            resolve(&call.name, input.request.session().current_catalog())
        else {
            return Ok(self.governed_typed_error(procedure_not_registered(&call.name), statement));
        };
        let pin = match self
            .service
            .product_command_router
            .catalog
            .acquire_procedure_binding(&catalog)
        {
            Ok(Some(pin))
                if pin
                    .binding()
                    .metadata()
                    .system_routines()
                    .contains(&routine) =>
            {
                pin
            }
            Err(error) => {
                return Ok(
                    self.governed_typed_error(product_command_service_error(error), statement)
                );
            }
            _ => {
                return Ok(
                    self.governed_typed_error(procedure_not_registered(&call.name), statement)
                );
            }
        };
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
                procedure: call
                    .name
                    .parts
                    .last()
                    .expect("resolved name")
                    .value
                    .to_ascii_lowercase(),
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
                    arguments(
                        &source,
                        &call,
                        routine,
                        &mut context.constant_port_with_parameters(parameters.as_deref()),
                    )
                    .map_err(RoutedExecutionError::Application)
                },
            )
            .await?;
            let text = match prepared {
                Ok(text) => text,
                Err(e) => return Ok((Err(e), root)),
            };
            let procedure = match text.as_deref() {
                Some(sql) => ConnectorProcedure::Execute(sql),
                None => ConnectorProcedure::FlushMetadataCache,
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

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_sql_parser::parser::parse_statement;
    struct Refuse;
    impl DdlPropertyConstantPort for Refuse {
        fn evaluate(
            &mut self,
            _: &ast::Expr,
            target: RequiredConstantTarget,
        ) -> Result<novarocks_constant_types::ConstantValue, DdlPropertyConstantError> {
            assert_eq!(target, RequiredConstantTarget::Varchar);
            Err(DdlPropertyConstantError::invalid_value("confidential text"))
        }
    }
    fn parse(sql: &str) -> ast::TrinoCall {
        let ast::TrinoStatement::Call(call) = parse_statement(sql).unwrap() else {
            panic!("expected CALL")
        };
        call
    }
    #[test]
    fn catalog_procedure_uses_explicit_or_current_catalog() {
        let name = parse("CALL db.system.execute('SELECT 1')").name;
        let (catalog, routine) = resolve(&name, Some("other")).unwrap();
        assert_eq!((catalog.as_str(), routine), ("db", Routine::Execute));
        let sql = "CALL system.flush_metadata_cache()";
        let flush = parse(sql);
        assert!(resolve(&flush.name, None).is_none());
        let (catalog, routine) = resolve(&flush.name, Some("cur")).unwrap();
        assert_eq!(
            (catalog.as_str(), routine),
            ("cur", Routine::FlushMetadataCache)
        );
        assert!(
            arguments(sql, &flush, routine, &mut Refuse)
                .unwrap()
                .is_none()
        );
        for sql in [
            "CALL x.system.query('x')",
            "CALL system.runtime.kill_query('x')",
            "CALL x.other.execute('x')",
        ] {
            assert!(resolve(&parse(sql).name, Some("cur")).is_none());
        }
    }
    #[test]
    fn catalog_procedure_rejects_arguments_without_echoing_sql() {
        for sql in [
            "CALL db.system.execute()",
            "CALL db.system.execute(a=>'x')",
            "CALL db.system.execute('x','y')",
            "CALL db.system.execute(query=>'x')",
            "CALL db.system.flush_metadata_cache(1)",
        ] {
            let call = parse(sql);
            let (_, routine) = resolve(&call.name, None).unwrap();
            let err = arguments(sql, &call, routine, &mut Refuse).unwrap_err();
            assert!(!err.to_string().contains("confidential text"));
        }
    }
}
