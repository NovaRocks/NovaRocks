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

//! Typed root session preparation within the original Read or EXPLAIN Action.

use super::session_property_computation::{PreparedQuerySession, QuerySessionPreparation};
use super::*;
use crate::planning_cpu::CoordinatorPlanningCpuSource;

use crate::session_control::{
    ClientQueryTiming, GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
    StatementActionValue,
};
use crate::{api::StatementBackendHealthFailure, sql::trino_admission::TrinoStatementSource};
use novarocks_sql::compiler::SqlPreparedParameters;
use std::task::{Context, Poll};

#[derive(Clone)]
pub struct QueryActionEnvironment {
    pub compiler: compiler::CoordinatorQueryCompiler,
    pub topology: WorkerTopologyService,
    pub role: ClusterRole,
    pub optimizer_limit: u64,
    pub session_properties: Arc<crate::sql::session::registry::SessionPropertyRegistry>,
    pub session_catalogs: SessionCatalogService,
    pub launcher: Arc<dyn LogicalExecutionLauncher>,
}
pub(super) struct QueryActionInputs {
    pub(super) scope: crate::cancellation::deadlines::StatementContext,
    pub(super) deadline: Option<Instant>,
    pub(super) cancellation: QueryCancellationView,
    pub(super) window: ResultWindowAlias,
    pub(super) parameters: Option<Arc<SqlPreparedParameters>>,
    pub(super) planning_cpu: Option<Arc<CoordinatorPlanningCpuSource>>,
    pub(super) timing: Option<ClientQueryTiming>,
    pub(super) statement_time: novarocks_scalar_types::StatementTimeEnvironment,
    #[cfg(novarocks_dev_controls)]
    pub(super) observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    pub(super) statement_token: StatementToken,
}

#[expect(
    clippy::large_enum_variant,
    reason = "Both preparation paths are already carried inside the boxed governed query action."
)]
pub enum QueryFamilyPreparation {
    Ready(Option<PreparedQuerySession>),
    Declared(QuerySessionPreparation),
}

/// The original registered Action owns both the prefix and the normal body.
pub struct ScopedQueryAction {
    pub facts: Option<Arc<crate::query_control::ClientQueryFacts>>,
    pub preparation: QueryFamilyPreparation,
    pub environment: QueryActionEnvironment,
    pub source: TrinoStatementSource,
    pub planning_cpu: Arc<CoordinatorPlanningCpuSource>,
    pub action: Option<Box<dyn GovernedStatementAction>>,
    pub statement_time: novarocks_scalar_types::StatementTimeEnvironment,
    #[cfg(novarocks_dev_controls)]
    pub observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    pub statement_token: StatementToken,
}

impl GovernedStatementAction for ScopedQueryAction {
    fn reports_progress(&self) -> bool {
        true
    }
    fn external_effect_disposition(
        &self,
    ) -> Option<crate::api::StatementExternalEffectDisposition> {
        self.action
            .as_ref()
            .and_then(|action| action.external_effect_disposition())
    }

    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        let preparation = match &self.preparation {
            QueryFamilyPreparation::Ready { .. } => None,
            QueryFamilyPreparation::Declared(preparation) => preparation.local_health_failure(),
        };
        preparation.or_else(|| {
            self.action
                .as_ref()
                .and_then(|action| action.local_health_failure())
        })
    }

    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        if let Some(action) = self.action.as_mut() {
            return action.handoff_residual_in(target);
        }
        // A prefix business result can be returned only after CPU receive
        // proves actual exit and the original queue future has been retired.
        Ok(())
    }

    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        if self.action.is_none() {
            let prepared = match &mut self.preparation {
                QueryFamilyPreparation::Ready(input) => input
                    .take()
                    .ok_or_else(|| internal_error("query lost its original input"))?,
                QueryFamilyPreparation::Declared(preparation) => {
                    match preparation.poll(owner, cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(result) => result?,
                    }
                }
            };
            if !matches!(prepared.statement, QueryFamily::Show(_))
                && !prepared.statement.query().session_properties.is_empty()
                && let Some(facts) = &self.facts
            {
                facts.record_statement_session(
                    prepared.state.client_query_session(self.statement_time),
                );
            }
            if let Some(statement) = owner.decision() {
                statement.freeze_connector_session(
                    prepared.state.property_inputs(),
                    prepared
                        .state
                        .statement_time(self.statement_time)
                        .zone
                        .name(),
                );
            }
            let settings = prepared.state.execution_settings();
            owner.freeze_memory_limits(settings.cluster_memory_limits());
            if let Some(limit) = settings.query_max_planning_time()
                && let Some(statement) = owner.decision()
            {
                statement.freeze_planning_limit(limit.clone());
            }
            let window = owner
                .result_window_alias()
                .ok_or_else(|| internal_error("scoped query lacks its admitted window"))?;
            let inputs = QueryActionInputs {
                scope: owner.scope().clone(),
                deadline: owner
                    .cancellation()
                    .deadline()
                    .map(tokio::time::Instant::into_std),
                cancellation: owner.query_cancellation(),
                window,
                parameters: prepared.parameters,
                planning_cpu: Some(Arc::clone(&self.planning_cpu)),
                timing: owner.client_query_timing(),
                statement_time: self.statement_time,
                #[cfg(novarocks_dev_controls)]
                observation: self.observation.clone(),
                #[cfg(novarocks_dev_controls)]
                statement_token: self.statement_token,
            };
            let family =
                prepared.state.presentation().copied().ok_or_else(|| {
                    internal_error("scoped query requires an explicit presentation")
                })?;
            self.action = Some(match prepared.statement {
                QueryFamily::Read(query) => read_action::build_read_action(
                    &self.environment,
                    inputs,
                    Arc::clone(self.source.sql()),
                    read_action::ReadQueryInput::Query(query),
                    prepared.state,
                    CoordinatorQueryPurpose::ClientRows,
                )?,
                QueryFamily::Show(show) => read_action::build_read_action(
                    &self.environment,
                    inputs,
                    Arc::clone(self.source.sql()),
                    read_action::ReadQueryInput::Show(show),
                    prepared.state,
                    CoordinatorQueryPurpose::ClientRows,
                )?,
                QueryFamily::Explain(explain) => explain_action::build_explain_action(
                    &self.environment,
                    inputs,
                    self.source.sql().to_string(),
                    explain,
                    prepared.state,
                    family,
                )?,
            });
        }
        self.action
            .as_mut()
            .expect("ready original query action")
            .poll_action(owner, cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_query_admission_moves_the_same_query_through_the_existing_window_classes() {
        use crate::sql::trino_admission::{TrinoStatementAction, admit_trino_statement};
        use novarocks_sql_parser::ast::SyntaxEq;
        for (sql, query_sql, expected) in [
            ("SELECT 1", "SELECT 1", ResultWindowClass::Client),
            (
                "EXPLAIN (TYPE LOGICAL) SELECT 1",
                "SELECT 1",
                ResultWindowClass::Local,
            ),
            (
                "EXPLAIN ANALYZE VERBOSE WITH SESSION task_concurrency = 2 SELECT 1",
                "WITH SESSION task_concurrency = 2 SELECT 1",
                ResultWindowClass::Internal,
            ),
        ] {
            let statement = novarocks_sql_parser::parser::parse_statement(sql).unwrap();
            let TrinoStatementAction::Query(action) =
                admit_trino_statement(sql, statement).unwrap()
            else {
                panic!("original query entry: {sql}");
            };
            let family = QueryFamily::from_trino(action);
            assert_eq!(family.window_class(), expected);
            let query = novarocks_sql_parser::parser::parse_query(query_sql).unwrap();
            assert!(family.query().syntax_eq(&query));
        }
    }
}
