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

//! Table procedures share statement authorization and dispatch.
use super::table_procedure::{BoundTableProcedure, TableProcedureKind};
use crate::session_error::{QueryServiceError, QueryServiceErrorKind};
use novarocks_sql_parser::ast::{TrinoMaterializedViewExecute, TrinoTableExecute};
pub async fn check_table_procedure(
    access: &novarocks_access_control::StatementAccess,
    catalog: &str,
    table: novarocks_access_control::TableName,
    statement: &TrinoTableExecute,
    kind: TableProcedureKind,
) -> novarocks_access_control::AccessResult {
    let branch = statement.table.branch.as_ref().map(|id| id.value.clone());
    check_procedure_access(
        access,
        catalog,
        table.clone(),
        branch.clone(),
        &statement.procedure_name.value,
    )
    .await?;
    if kind == TableProcedureKind::AddFiles {
        use novarocks_access_control::CatalogAction;
        access
            .check_catalog(catalog, CatalogAction::InsertIntoTable { table, branch })
            .await?;
    }
    Ok(())
}

pub async fn check_mv_procedure(
    access: &novarocks_access_control::StatementAccess,
    catalog: &str,
    view: novarocks_access_control::TableName,
    statement: &TrinoMaterializedViewExecute,
) -> novarocks_access_control::AccessResult {
    check_procedure_access(access, catalog, view, None, &statement.procedure_name.value).await
}

async fn check_procedure_access(
    access: &novarocks_access_control::StatementAccess,
    catalog: &str,
    target: novarocks_access_control::TableName,
    branch: Option<String>,
    procedure: &str,
) -> novarocks_access_control::AccessResult {
    use novarocks_access_control::CatalogAction;
    access
        .check_catalog(
            catalog,
            CatalogAction::ExecuteTableProcedure {
                table: target.clone(),
                procedure: procedure.to_lowercase(),
            },
        )
        .await?;
    access
        .check_select_from_columns(catalog, target, branch, Default::default())
        .await
}

/// Select an owner only after the argument binder has accepted the original call.
pub enum TableOperation<'a> {
    Maintenance(BoundTableProcedure<'a>),
    AddFiles(BoundTableProcedure<'a>),
    Schema(BoundTableProcedure<'a>),
    UnsetProperties(BoundTableProcedure<'a>),
    Tag(BoundTableProcedure<'a>),
    #[cfg(novarocks_dev_controls)]
    EqualityDelete(BoundTableProcedure<'a>),
}

pub fn route(bound: BoundTableProcedure<'_>) -> TableOperation<'_> {
    match bound.declaration().kind() {
        TableProcedureKind::Optimize
        | TableProcedureKind::OptimizeManifests
        | TableProcedureKind::RollbackToSnapshot
        | TableProcedureKind::DropExtendedStats
        | TableProcedureKind::ExpireSnapshots
        | TableProcedureKind::RemoveOrphanFiles => TableOperation::Maintenance(bound),
        TableProcedureKind::AddFiles => TableOperation::AddFiles(bound),
        TableProcedureKind::MoveColumn | TableProcedureKind::SetColumnNotNull => {
            TableOperation::Schema(bound)
        }
        TableProcedureKind::UnsetExtraProperties => TableOperation::UnsetProperties(bound),
        TableProcedureKind::CreateTag | TableProcedureKind::DropTag => TableOperation::Tag(bound),
        #[cfg(novarocks_dev_controls)]
        TableProcedureKind::AddEqualityDelete => TableOperation::EqualityDelete(bound),
    }
}
pub fn declaration_mismatch() -> QueryServiceError {
    QueryServiceError::new(
        QueryServiceErrorKind::Internal,
        "Table procedure value differs from its declaration",
    )
}

/// Check policies on the public target before loading columns or running a procedure.
pub async fn check_target_policies(
    access: &novarocks_access_control::StatementAccess,
    catalog: &str,
    table: novarocks_access_control::TableName,
    columns: impl std::future::Future<
        Output = Result<novarocks_access_control::Names, QueryServiceError>,
    >,
) -> Result<(), QueryServiceError> {
    use novarocks_access_control::ColumnMaskError;
    if !access.policy.may_supply_policies(catalog)? {
        return Ok(());
    }
    let unsupported = |reason: &str| {
        QueryServiceError::new(
            QueryServiceErrorKind::Unsupported,
            format!("Cannot execute table procedure on a table with {reason}"),
        )
    };
    if !access
        .policy
        .get_row_filters(&access.subject, catalog, &table)
        .await?
        .is_empty()
    {
        return Err(unsupported("row filters"));
    }
    let columns = columns.await?;
    match access
        .policy
        .get_column_masks(&access.subject, catalog, &table, &columns)
        .await
    {
        Ok(masks) if masks.is_empty() => Ok(()),
        Ok(_) | Err(ColumnMaskError::Duplicate { .. }) => Err(unsupported("column masks")),
        Err(ColumnMaskError::Access(e)) => Err(e.into()),
    }
}
