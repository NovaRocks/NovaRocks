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

use novarocks_sql::compiler::{CatalogRelationFact, SqlCompileError};
pub async fn wait_for_access<T>(
    stop: &novarocks_resource_api::stop::StopToken,
    span: novarocks_sql_parser::Span,
    check: impl Future<Output = novarocks_access_control::AccessResult<T>>,
) -> Result<T, SqlCompileError> {
    tokio::select! {
        biased;
        () = stop.stopped() => Err(SqlCompileError::Cancelled),
        result = check => result.map_err(|error| SqlCompileError::access(error, span)),
    }
}

// Design: ADR-0369 (docs/adr/ADR-0369-authorize-view-bodies-in-their-execution-context.md)
/// Resolve identities after collecting the whole batch, including local views.
/// Blank owners are rejected by the analyzer at the original view reference.
pub async fn complete_view_owners(
    facts: &mut [CatalogRelationFact],
    owners: &crate::admitted_query_context::ViewOwners,
    groups: &dyn novarocks_access_control::UserGroups,
    stop: &novarocks_resource_api::stop::StopToken,
) -> Result<(), SqlCompileError> {
    use novarocks_connector_types::ViewExecutionMode;
    use novarocks_sql::compiler::CatalogRelationOutcome;
    for fact in facts {
        if let CatalogRelationOutcome::View(view) = fact.outcome()
            && let ViewExecutionMode::Definer { owner } = &view.execution_mode
            && !owner.trim().is_empty()
        {
            let subject = wait_for_access(
                stop,
                novarocks_sql_parser::SYNTHETIC,
                owners.resolve(groups, owner),
            )
            .await?;
            fact.set_view_owner(subject);
        }
    }
    Ok(())
}

pub async fn check_access_record(
    stop: &novarocks_resource_api::stop::StopToken,
    access: &novarocks_access_control::StatementAccess,
    read: &novarocks_sql::compiler::AccessRecord,
) -> Result<(), SqlCompileError> {
    use novarocks_access_control::{AccessError, CatalogAction, TableName};
    use novarocks_sql::compiler::{AccessTarget, CheckSubject};
    let subject = match &read.context.subject {
        CheckSubject::Statement => &access.subject,
        CheckSubject::Explicit(subject) => subject,
    };
    let delegated = read.context.delegated;
    let (catalog, action) = match &read.target {
        AccessTarget::Relation(target) => {
            let table = TableName::for_column_access(
                &target.relation.namespace,
                &target.relation.table,
                target.connector_column_source.as_deref(),
            );
            let branch = target.branch.clone();
            let columns = target.columns.clone();
            (
                &target.relation.catalog,
                if delegated {
                    CatalogAction::CreateViewWithSelectFromColumns {
                        table,
                        branch,
                        columns,
                    }
                } else {
                    CatalogAction::SelectFromColumns {
                        table,
                        branch,
                        columns,
                    }
                },
            )
        }
        AccessTarget::Function {
            catalog,
            schema,
            function,
        } => {
            let schema = schema.clone();
            let function = function.clone();
            (
                catalog,
                if delegated {
                    CatalogAction::CreateViewWithExecuteFunction { schema, function }
                } else {
                    CatalogAction::ExecuteFunction { schema, function }
                },
            )
        }
    };
    wait_for_access(stop, read.span, async {
        access
            .policy
            .check_catalog(subject, catalog, &action)
            .await
            .map_err(|error| match error {
                AccessError::Denied(message) if delegated => AccessError::Denied(format!(
                    "View owner does not have sufficient privileges: {message}"
                )),
                other => other,
            })
    })
    .await
}

pub fn caller_access(
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
    policy: std::sync::Arc<dyn novarocks_access_control::SystemAccessControl>,
) -> Result<novarocks_access_control::StatementAccess, SqlCompileError> {
    let novarocks_connector_types::OperationIdentity::Statement(subject) = context.identity()
    else {
        return Err(SqlCompileError::InvalidRequest(
            "Statement relation access requires an authenticated caller".into(),
        ));
    };
    Ok(novarocks_access_control::StatementAccess {
        subject: subject.clone(),
        policy,
    })
}

/// Check only names the selected JSON document must expose, as the caller.
pub async fn check_plan_names(
    stop: &novarocks_resource_api::stop::StopToken,
    access: &novarocks_access_control::StatementAccess,
    names: &novarocks_sql::compiler::PlanNames,
) -> Result<(), SqlCompileError> {
    use novarocks_access_control::AccessError;
    wait_for_access(stop, novarocks_sql_parser::SYNTHETIC, async {
        for (catalog, objects) in &names.0 {
            let mut tables = novarocks_access_control::Tables::new();
            let mut columns = novarocks_access_control::Columns::new();
            for (table, fields) in objects {
                if fields.is_empty() {
                    tables.insert(table.clone());
                } else {
                    columns.insert(table.clone(), fields.clone());
                }
            }
            if (!tables.is_empty()
                && access.filter_tables(catalog, tables.clone()).await? != tables)
                || (!columns.is_empty()
                    && access.filter_columns(catalog, columns.clone()).await? != columns)
            {
                return Err(AccessError::Denied(
                    "Cannot display protected plan details".into(),
                ));
            }
        }
        Ok(())
    })
    .await
}

/// Let the statement detail describe this plan if its submitter can see every
/// name in it. A refusal withholds the descriptions and fails nothing.
pub async fn show_plan(
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
    policy: std::sync::Arc<dyn novarocks_access_control::SystemAccessControl>,
    display: Option<&novarocks_sql::compiler::PlanDisplayDraft>,
) {
    let Some(display) = display else {
        return;
    };
    let Some(names) = display.names() else {
        return;
    };
    let checked = async {
        let access = caller_access(context, policy)?;
        check_plan_names(context.stop(), &access, names).await
    }
    .await;
    match checked {
        Ok(()) => display.allow(),
        Err(error) => tracing::debug!(%error, "Plan descriptions are withheld"),
    }
}

#[cfg(test)]
mod tests;
