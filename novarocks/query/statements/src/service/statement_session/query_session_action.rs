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

use super::*;
use crate::{
    service::{
        QueryFamily,
        query_session_action::{QueryActionEnvironment, QueryFamilyPreparation, ScopedQueryAction},
        session_property_computation::{
            PreparedQuerySession, QuerySessionPreparation, QuerySessionPreparationInput,
        },
    },
    sql::trino_admission::TrinoStatementSource,
};
use novarocks_sql::compiler::SqlPreparedParameters;
impl CoordinatorQueryService {
    pub(super) fn query_environment(&self) -> QueryActionEnvironment {
        QueryActionEnvironment {
            compiler: self.query_compiler.clone(),
            topology: self.topology.clone(),
            role: self.role,
            optimizer_limit: self.optimizer_query_mem_limit_bytes,
            session_properties: Arc::clone(&self.session_properties),
            session_catalogs: Arc::clone(&self.session_catalog_resolver),
            launcher: Arc::clone(&self.logical_execution_launcher),
        }
    }
}

impl CoordinatorQuerySession {
    pub(super) async fn execute_trino_query_family(
        &self,
        group: ResourceGroup,
        statement_source: TrinoStatementSource,
        parameters: Option<Arc<SqlPreparedParameters>>,
        action: crate::sql::trino_admission::TrinoQueryAction,
        statement_time: novarocks_scalar_types::StatementTimeEnvironment,
    ) -> Result<StatementResult, QueryServiceError> {
        let family = QueryFamily::from_trino(action);
        use crate::{
            session::{StatementAdmission, StatementOutputShape},
            statement_kind::StatementKind,
        };
        let kind = match &family {
            QueryFamily::Read(_) | QueryFamily::Show(_) => StatementKind::Query,
            QueryFamily::Explain(_) => StatementKind::Explain,
        };
        let admitted = StatementAdmission {
            kind,
            shape: StatementOutputShape::ResultSet,
        };
        self.execute_query_family(
            group,
            statement_source,
            parameters,
            family,
            admitted,
            statement_time,
        )
        .await
    }

    async fn execute_query_family(
        &self,
        group: ResourceGroup,
        statement_source: TrinoStatementSource,
        parameters: Option<Arc<SqlPreparedParameters>>,
        family: QueryFamily,
        admitted: crate::session::StatementAdmission,
        statement_time: novarocks_scalar_types::StatementTimeEnvironment,
    ) -> Result<StatementResult, QueryServiceError> {
        let source = statement_source.sql().clone();
        self.publish_admission(admitted)?;
        let class = family.window_class();
        let needs_properties = !matches!(family, QueryFamily::Show(_))
            && (!family.query().session_properties.is_empty()
                || parameters.as_ref().is_some_and(|parameters| {
                    !parameters.contextual_needs(family.query()).is_empty()
                }));
        #[cfg(novarocks_dev_controls)]
        let is_read = class == ResultWindowClass::Client;
        let token = self.token()?;
        let original = self.state.lock().map_err(poisoned_state)?.clone();
        let query_control = &self.service.query_control;
        let statement = if needs_properties {
            query_control.begin_governed_query_session_preparation(
                token,
                &self.service.statement_service,
                Arc::clone(&source),
                class,
                group,
            )
        } else {
            let (deadline, timeout_ms) = governed_query_deadline(&original)?;
            query_control
                .begin_queued_governed_query_statement_with_result(
                    token,
                    &self.service.statement_service,
                    deadline.map(tokio::time::Instant::from_std),
                    timeout_ms,
                    Some(Arc::clone(&source)),
                    class,
                    statement_scheduling(group, &original)?,
                )
                .await
        }
        .map_err(crate::session_outcome::governed_statement_begin_error)?;
        self.bind_query_credentials(&statement);
        let planning_cpu = self
            .service
            .query_compiler
            .statement_planning_cpu_source(&statement.query_cancellation());
        #[cfg(novarocks_dev_controls)]
        let observation = match self
            .service
            .statement_observation
            .as_ref()
            .map(|owner| owner.bind_statement(statement.token(), &source))
            .transpose()
        {
            Ok(observation) => observation.flatten(),
            Err(error) => return Ok(self.governed_typed_error(internal_error(error), statement)),
        };
        #[cfg(novarocks_dev_controls)]
        let handoff_statement = statement.token();
        #[cfg(novarocks_dev_controls)]
        let handoff_target = observation
            .as_ref()
            .and_then(|handle| handle.statement_target());
        let preparation = if needs_properties {
            QueryFamilyPreparation::Declared(QuerySessionPreparation::new(
                QuerySessionPreparationInput {
                    access: self.access.clone(),
                    source: Arc::clone(&source),
                    parameters,
                    statement: family,
                    original,
                    statement_time,
                    compiler: self.service.query_compiler.clone(),
                    registry: Arc::clone(&self.service.session_properties),
                    catalogs: self.service.session_catalog_resolver.clone(),
                    interpreter: Arc::clone(&self.service.required_constant_interpreter),
                },
                Arc::clone(&planning_cpu),
            ))
        } else {
            QueryFamilyPreparation::Ready(Some(PreparedQuerySession {
                statement: family,
                parameters,
                state: original,
            }))
        };
        let action = ScopedQueryAction {
            facts: self.query_facts(),
            preparation,
            environment: self.service.query_environment(),
            source: statement_source,
            planning_cpu,
            action: None,
            statement_time,
            #[cfg(novarocks_dev_controls)]
            observation,
            #[cfg(novarocks_dev_controls)]
            statement_token: statement.token(),
        };
        let result = self
            .execute_observed_statement_action(statement, Box::new(action))
            .await?;
        if let StatementResult::GovernedQuery(immediate) = &result
            && immediate.result().logical_deprecation().is_some()
            && let Some(facts) = self.query_facts()
        {
            facts.record_warnings(crate::api::LogicalDeprecation::WARNINGS);
        }
        #[cfg(novarocks_dev_controls)]
        if is_read {
            self.finish_observed_read_handoff(handoff_statement, handoff_target, &result)
                .await?;
        }
        Ok(result)
    }
}
