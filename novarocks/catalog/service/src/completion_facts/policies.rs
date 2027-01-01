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

//! Select policy SQL and expression identities asynchronously. The compiler
//! owns parsing, recursive dependency discovery and type checking.
use super::{SqlCompileError, wait_for_access};
use novarocks_access_control::{
    AccessError, AccessSubject, CatalogAction, ColumnMaskError, Names, PolicyExpression,
    StatementAccess, TableName, UserGroups,
};
use novarocks_query::admitted_query_context::ViewOwners;
use novarocks_resource_api::stop::StopToken;
use novarocks_sql::analyze_error::AnalyzeError;
use novarocks_sql::compiler::{
    CatalogRelationFact, CatalogRelationNeed, CheckSubject, RelationPolicyFacts,
    RelationPolicyRequest, SelectedPolicy,
};
use novarocks_sql_parser::Span;

pub struct PolicyReader<'a> {
    pub access: &'a StatementAccess,
    pub groups: &'a dyn UserGroups,
    pub identities: &'a ViewOwners,
    pub stop: &'a StopToken,
}

impl PolicyReader<'_> {
    pub async fn expression(
        &self,
        policy: PolicyExpression,
        span: Span,
    ) -> Result<SelectedPolicy, SqlCompileError> {
        let subject = match policy.environment_user {
            Some(user) => Some(
                wait_for_access(
                    self.stop,
                    span,
                    self.identities.resolve(self.groups, &user.into()),
                )
                .await?,
            ),
            None => None,
        };
        Ok(SelectedPolicy {
            sql: policy.sql,
            subject,
        })
    }

    pub async fn resolve(
        &self,
        qualify: impl Fn(
            &mut RelationPolicyFacts,
            &RelationPolicyRequest,
        ) -> Result<(), SqlCompileError>,
        needs: &[CatalogRelationNeed],
    ) -> Result<Vec<CatalogRelationFact>, SqlCompileError> {
        self.resolve_with_overlays(qualify, needs, &[]).await
    }

    pub async fn resolve_with_overlays(
        &self,
        qualify: impl Fn(
            &mut RelationPolicyFacts,
            &RelationPolicyRequest,
        ) -> Result<(), SqlCompileError>,
        needs: &[CatalogRelationNeed],
        overlays: &[novarocks_query::read_catalog::QueryLocalTableOverlay],
    ) -> Result<Vec<CatalogRelationFact>, SqlCompileError> {
        let mut facts = Vec::with_capacity(needs.len());
        for need in needs {
            let request = need.policy_request().ok_or_else(|| {
                SqlCompileError::InvalidRequest("mixed policy and table requests".into())
            })?;
            let mut policies = match overlays.iter().find_map(|o| o.mutation_policies(request)) {
                Some(frozen) => frozen,
                None => self.read(request).await?,
            };
            if request.hide_inaccessible_columns {
                let subject = match &request.context.subject {
                    CheckSubject::Statement => &self.access.subject,
                    CheckSubject::Explicit(subject) => subject,
                };
                let table = TableName::for_column_access(
                    &request.relation.namespace,
                    &request.relation.table,
                    request.connector_column_source.as_deref(),
                );
                let columns = novarocks_access_control::Columns::from([(
                    table.clone(),
                    request.columns.clone(),
                )]);
                let mut visible = wait_for_access(
                    self.stop,
                    request.span,
                    self.access
                        .policy
                        .filter_columns(subject, &request.relation.catalog, columns),
                )
                .await?;
                // Access filtering omits a table when no column survives.
                policies.wildcard_columns = Some(visible.remove(&table).unwrap_or_default());
            }
            qualify(&mut policies, request)?;
            facts.push(CatalogRelationFact::policies(need, policies));
        }
        Ok(facts)
    }

    async fn read(
        &self,
        request: &RelationPolicyRequest,
    ) -> Result<RelationPolicyFacts, SqlCompileError> {
        let subject = match &request.context.subject {
            CheckSubject::Statement => &self.access.subject,
            CheckSubject::Explicit(subject) => subject,
        };
        let table = TableName::for_column_access(
            &request.relation.namespace,
            &request.relation.table,
            request.connector_column_source.as_deref(),
        );
        let catalog = &request.relation.catalog;
        let policy_target = TableName::new(&request.relation.namespace, &request.relation.table);
        let masks = self
            .masks(
                subject,
                catalog,
                &policy_target,
                &request.columns,
                request.span,
            )
            .await?;
        let mut facts = RelationPolicyFacts::default();
        for (column, mask) in masks {
            facts.matched_masks.insert(column.clone());
            let columns = Names::from([column.clone()]);
            let branch = request.branch.clone();
            let action = if request.context.delegated {
                CatalogAction::CreateViewWithSelectFromColumns {
                    table: table.clone(),
                    branch,
                    columns,
                }
            } else {
                CatalogAction::SelectFromColumns {
                    table: table.clone(),
                    branch,
                    columns,
                }
            };
            // A denial only skips analyzing this mask. A later reference to
            // the column still requires its own ordinary privilege check.
            let readable = wait_for_access(self.stop, request.span, async {
                match self
                    .access
                    .policy
                    .check_catalog(subject, catalog, &action)
                    .await
                {
                    Ok(()) => Ok(true),
                    Err(AccessError::Denied(_)) => Ok(false),
                    Err(e) => Err(e),
                }
            })
            .await?;
            if readable {
                facts
                    .masks
                    .insert(column, self.expression(mask, request.span).await?);
            }
        }
        for filter in wait_for_access(
            self.stop,
            request.span,
            self.access
                .policy
                .get_row_filters(subject, catalog, &policy_target),
        )
        .await?
        {
            facts
                .filters
                .push(self.expression(filter, request.span).await?);
        }
        Ok(facts)
    }

    pub async fn masks(
        &self,
        subject: &AccessSubject,
        catalog: &str,
        table: &TableName,
        columns: &Names,
        span: Span,
    ) -> Result<novarocks_access_control::ColumnMasks, SqlCompileError> {
        let result = tokio::select! {
            biased;
            () = self.stop.stopped() => return Err(SqlCompileError::Cancelled),
            masks = self.access.policy.get_column_masks(subject, catalog, table, columns) => masks,
        };
        result.map_err(|error| match error {
            ColumnMaskError::Access(error) => SqlCompileError::access(error, span),
            ColumnMaskError::Duplicate { column } => AnalyzeError::invalid_policy(
                true,
                format!(
                    "Multiple column masks for '{catalog}.{}.{}.{column}'",
                    table.schema, table.table
                ),
                span,
            )
            .into(),
        })
    }
}
