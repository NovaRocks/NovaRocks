// SPDX-License-Identifier: Apache-2.0

use novarocks_query::preparation::property_cpu_context::PropertyCpuContext;

use crate::application::StatisticsColumnIntent;
use novarocks_connector_api::connector::ConnectorStatisticsSession;
use novarocks_query::{
    session_error::QueryServiceError, sql::trino_table_command::prepare_trino_analyze,
};
use novarocks_sql::semantic::StatisticsSqlCommand;
use novarocks_sql_parser::ast::TrinoAnalyze;
use std::sync::Arc;

pub struct AnalyzeProperties {
    pub source: Arc<str>,
    pub syntax: TrinoAnalyze,
    pub context: PropertyCpuContext,
    pub cpu: Arc<dyn AnalyzePlanningCpu>,
}

pub struct AnalyzePropertyCpuInput {
    pub source: Arc<str>,
    pub syntax: TrinoAnalyze,
    pub context: PropertyCpuContext,
    pub statistics: ConnectorStatisticsSession,
}

impl AnalyzePropertyCpuInput {
    pub fn run(self) -> Result<StatisticsColumnIntent, QueryServiceError> {
        let declarations = self
            .statistics
            .analyze_property_declarations()
            .map_err(|error| {
                QueryServiceError::from_failure_cause(
                    novarocks_failure_types::SharedFailureCause::new(error),
                )
            })?;
        let mut constants = self.context.constant_port();
        let StatisticsSqlCommand::AnalyzeTable { columns, .. } = prepare_trino_analyze(
            &self.source,
            &self.syntax,
            &declarations,
            &mut constants,
            &self.context.control,
        )?
        else {
            unreachable!("ANALYZE prepares a single statistics column intent");
        };
        Ok(match columns {
            None => StatisticsColumnIntent::AllColumns,
            Some(columns) => StatisticsColumnIntent::Explicit(columns),
        })
    }
}

use novarocks_query::api::StatementBackendHealthFailure;
#[async_trait::async_trait]
pub trait AnalyzePlanningCpu: Send + Sync {
    async fn analyze_properties(
        &self,
        input: AnalyzePropertyCpuInput,
    ) -> Result<Result<StatisticsColumnIntent, QueryServiceError>, StatementBackendHealthFailure>;
    fn poll_closed(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), StatementBackendHealthFailure>>;
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure>;
}
