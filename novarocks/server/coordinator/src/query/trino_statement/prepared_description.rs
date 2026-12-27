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
pub(super) use novarocks_query::service::prepared_description::capture_catalog_facts;
use novarocks_query::service::prepared_description::{
    DescriptionRequest, build_description_action,
};
use novarocks_query::sql::trino_admission::{
    TrinoDescriptionAction, TrinoDescriptionKind, TrinoStatementSource,
};
use novarocks_sql::compiler::SqlPreparedParameters;
impl CoordinatorQuerySession {
    pub(super) async fn execute_trino_describe(
        &self,
        group: ResourceGroup,
        source: TrinoStatementSource,
        description: TrinoDescriptionAction,
        parameters: Option<Arc<SqlPreparedParameters>>,
        statement_started_at: std::time::SystemTime,
        statement_time: novarocks_scalar_types::StatementTimeEnvironment,
    ) -> Result<QuerySessionStatement, QueryServiceError> {
        let parameters =
            parameters.ok_or_else(|| internal_error("Description has no parameter declaration"))?;
        let kind = match description.kind {
            TrinoDescriptionKind::Input => StatementKind::DescribeInput,
            TrinoDescriptionKind::Output => StatementKind::DescribeOutput,
        };
        let plan = CommandPlan::local(kind, StatementOutputShape::ResultSet);
        let (statement, state, deadline) = self.admit_command(source.sql(), &plan, group).await?;
        let result = match self
            .enter_command(
                source.sql(),
                statement_started_at,
                statement_time,
                None,
                statement,
                state,
                deadline,
            )
            .await?
        {
            CommandStart::Ready(entry) => {
                let CommandEntry { statement, input } = *entry;
                let action = build_description_action(
                    DescriptionRequest {
                        source,
                        description,
                        parameters,
                        input,
                        access: self.access.clone(),
                        compiler: self.service.query_compiler.clone(),
                        registry: self.service.session_properties.clone(),
                        catalogs: self.service.session_catalog_resolver.clone(),
                        interpreter: self.service.required_constant_interpreter.clone(),
                        writes: self.service.write_descriptions.clone(),
                    },
                    &self.state,
                );
                match action {
                    Ok(action) => {
                        self.execute_observed_statement_action(statement, action)
                            .await?
                    }
                    Err(error) => self.governed_typed_error(error, statement),
                }
            }
            CommandStart::Error(result) => *result,
        };
        Ok(QuerySessionStatement::output_owned(result, kind))
    }
}
