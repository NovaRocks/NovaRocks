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

use novarocks_resource_group_types::QueryType;
use novarocks_sql_parser::ast::TrinoStatement as Statement;

/// Trino 484 StatementUtils.getQueryType. Admission separately decides which
/// statements can run. EXECUTE wrappers have no entry of their own.
pub(super) fn query_type(mut statement: &Statement) -> Option<QueryType> {
    loop {
        match statement {
            Statement::Query(_) => return Some(QueryType::Select),
            Statement::Explain(_) => return Some(QueryType::Explain),
            Statement::ExplainAnalyze(node) => statement = &node.statement,
            Statement::DescribeInput(_)
            | Statement::DescribeOutput(_)
            | Statement::ShowCatalogs(_)
            | Statement::ShowColumns(_)
            | Statement::ShowCreate(_)
            | Statement::ShowFunctions(_)
            | Statement::ShowGrants(_)
            | Statement::ShowRoleGrants(_)
            | Statement::ShowRoles(_)
            | Statement::ShowSchemas(_)
            | Statement::ShowSession(_)
            | Statement::ShowStats(_)
            | Statement::ShowTables(_)
            | Statement::ShowBranches(_) => return Some(QueryType::Describe),
            Statement::TableExecute(_) | Statement::MaterializedViewExecute(_) => {
                return Some(QueryType::AlterTableExecute);
            }
            Statement::CreateTableAsSelect(_)
            | Statement::RefreshMaterializedView(_)
            | Statement::Insert(_) => return Some(QueryType::Insert),
            Statement::Update(_) => return Some(QueryType::Update),
            Statement::Delete(_) => return Some(QueryType::Delete),
            Statement::Merge(_) => return Some(QueryType::Merge),
            Statement::Analyze(_) => return Some(QueryType::Analyze),
            Statement::AddColumn(_)
            | Statement::Call(_)
            | Statement::Comment(_)
            | Statement::Commit(_)
            | Statement::CreateMaterializedView(_)
            | Statement::CreateCatalog(_)
            | Statement::CreateFunction(_)
            | Statement::CreateBranch(_)
            | Statement::CreateRole(_)
            | Statement::CreateSchema(_)
            | Statement::CreateTable(_)
            | Statement::CreateView(_)
            | Statement::Deallocate(_)
            | Statement::Deny(_)
            | Statement::DropCatalog(_)
            | Statement::DropColumn(_)
            | Statement::DropFunction(_)
            | Statement::DropBranch(_)
            | Statement::DropMaterializedView(_)
            | Statement::DropRole(_)
            | Statement::DropSchema(_)
            | Statement::DropTable(_)
            | Statement::DropView(_)
            | Statement::TruncateTable(_)
            | Statement::FastForwardBranch(_)
            | Statement::Grant(_)
            | Statement::GrantRoles(_)
            | Statement::Prepare(_)
            | Statement::RefreshView(_)
            | Statement::RenameColumn(_)
            | Statement::RenameMaterializedView(_)
            | Statement::RenameSchema(_)
            | Statement::RenameTable(_)
            | Statement::RenameView(_)
            | Statement::ResetSession(_)
            | Statement::ResetSessionAuthorization(_)
            | Statement::Revoke(_)
            | Statement::RevokeRoles(_)
            | Statement::Rollback(_)
            | Statement::SetDefaultValue(_)
            | Statement::DropDefaultValue(_)
            | Statement::SetColumnType(_)
            | Statement::DropNotNullConstraint(_)
            | Statement::SetPath(_)
            | Statement::SetRole(_)
            | Statement::SetAuthorization(_)
            | Statement::SetSession(_)
            | Statement::SetSessionAuthorization(_)
            | Statement::SetProperties(_)
            | Statement::SetTimeZone(_)
            | Statement::StartTransaction(_)
            | Statement::Use(_) => return Some(QueryType::DataDefinition),
            Statement::Execute(_) | Statement::ExecuteImmediate(_) => return None,
        }
    }
}
