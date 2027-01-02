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

//! Trino task names derived only from the admitted statement kind.
use super::{StatementAdmission, StatementOutputShape};
use crate::statement_kind::StatementKind;

/// Returns a candidate update type. Row carriers suppress it except when
/// Trino table procedures report metrics and an update type.
fn update_type(kind: StatementKind) -> Option<&'static str> {
    use StatementKind::*;
    Some(match kind {
        Empty
        | Query
        | Explain
        | DescribeInput
        | DescribeOutput
        | ShowProcessList
        | ShowStats
        | ShowCreateSchema
        | ShowCreateTable
        | ExplainMaterializedViewRefresh
        | ShowCreateView
        | ShowCreateMaterializedView => return None,
        Analyze => "ANALYZE",
        CreateCatalog => "CREATE CATALOG",
        DropCatalog => "DROP CATALOG",
        CreateDatabase => "CREATE SCHEMA",
        DropDatabase => "DROP SCHEMA",
        CreateTable => "CREATE TABLE",
        DropTable => "DROP TABLE",
        RenameTable => "RENAME TABLE",
        TruncateTable => "TRUNCATE TABLE",
        AddColumn => "ADD COLUMN",
        DropColumn => "DROP COLUMN",
        RenameColumn => "RENAME COLUMN",
        AlterColumnType => "SET COLUMN TYPE",
        DropColumnNotNull => "DROP NOT NULL",
        CommentColumn | CommentTable | CommentMaterializedView => "COMMENT",
        SetTableProperties | AlterMaterializedViewProperties => "SET PROPERTIES",
        CreateBranch => "CREATE BRANCH",
        DropBranch => "DROP BRANCH",
        Call => "CALL",
        CreateMaterializedView => "CREATE MATERIALIZED VIEW",
        DropMaterializedView => "DROP MATERIALIZED VIEW",
        RenameMaterializedView => "RENAME MATERIALIZED VIEW",
        RefreshMaterializedView => "REFRESH MATERIALIZED VIEW",
        CreateView => "CREATE VIEW",
        SetViewAuthorization | SetMaterializedViewAuthorization => "SET AUTHORIZATION",
        DropView => "DROP VIEW",
        Insert => "INSERT",
        Delete => "DELETE",
        Update => "UPDATE",
        Merge => "MERGE",
        Prepare => "PREPARE",
        DeallocatePrepare => "DEALLOCATE",
        SetSession => "SET SESSION",
        SetSessionAuthorization => "SET SESSION AUTHORIZATION",
        ResetSessionAuthorization => "RESET SESSION AUTHORIZATION",
        SetTimeZone => "SET TIME ZONE",
        ResetSession => "RESET SESSION",
        Use => "USE",
        BeginTransaction => "START TRANSACTION",
        Commit => "COMMIT",
        Rollback => "ROLLBACK",
        // These NovaRocks statement forms have no Trino task counterpart.
        ReorderColumn => "REORDER COLUMN",
        SetColumnNotNull => "SET NOT NULL",
        UnsetTableProperties => "UNSET PROPERTIES",
        AddPartitionField => "ADD PARTITION FIELD",
        DropPartitionField => "DROP PARTITION FIELD",
        CreateTag => "CREATE TAG",
        DropTag => "DROP TAG",
        AddFiles | Optimize | RewriteManifests | RollbackToSnapshot | DropExtendedStats
        | ExpireSnapshots | RemoveOrphanFiles => "ALTER TABLE EXECUTE",
        MaterializedViewExecute => "ALTER MATERIALIZED VIEW EXECUTE",
        AlterMaterializedViewRefresh => "ALTER MATERIALIZED VIEW REFRESH",
        PauseMaterializedViewRefresh => "PAUSE MATERIALIZED VIEW REFRESH",
        ResumeMaterializedViewRefresh => "RESUME MATERIALIZED VIEW REFRESH",
        RepartitionMaterializedView => "REPARTITION MATERIALIZED VIEW",
        AddEqualityDelete => "ADD EQUALITY DELETE",
        KillQuery => "KILL QUERY",
        KillConnection => "KILL CONNECTION",
        Savepoint => "SAVEPOINT",
    })
}

impl StatementAdmission {
    /// The update type clients and observers read. A CALL has none until its
    /// route selected the actual carrier.
    pub fn update_type(self) -> Option<&'static str> {
        match self.shape {
            StatementOutputShape::Rows | StatementOutputShape::Empty => update_type(self.kind),
            StatementOutputShape::ResultSet
                if matches!(
                    self.kind,
                    StatementKind::AddFiles
                        | StatementKind::Optimize
                        | StatementKind::RewriteManifests
                        | StatementKind::RollbackToSnapshot
                        | StatementKind::DropExtendedStats
                        | StatementKind::ExpireSnapshots
                        | StatementKind::MaterializedViewExecute
                        | StatementKind::RemoveOrphanFiles
                ) =>
            {
                update_type(self.kind)
            }
            StatementOutputShape::ResultSet | StatementOutputShape::UndeterminedCall => None,
        }
    }
}

#[cfg(test)]
mod tests;
