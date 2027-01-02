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

//! Closed, spanless semantic values for SQL product commands.
//!
//! Parser AST nodes are intentionally absent from this module.  Query
//! Application lowers one admitted syntax node to one of these values before
//! selecting a role-local product adapter.  The values retain syntax facts
//! which are still meaningful to a product (for example `FORCE`, creation
//! policy, and maintenance options), but never retain a source span or a SQL
//! fragment that would invite reparsing at the application boundary.

use super::ObjectName;
use novarocks_catalog_types::schema::SqlType;

#[derive(Clone, Debug, PartialEq)]
pub enum CatalogSqlCommand {
    TruncateTable {
        table: ObjectName,
        target_ref: String,
    },
    CreateCatalog(CatalogCreateCommand),
    DropCatalog {
        name: String,
        if_exists: bool,
    },
    CreateDatabase {
        name: ObjectName,
        if_not_exists: bool,
        properties: Vec<(String, novarocks_connector_types::DdlPropertyValue)>,
    },
    DropDatabase {
        name: ObjectName,
        if_exists: bool,
        force: bool,
    },
    DropTable {
        name: ObjectName,
        if_exists: bool,
    },
    RenameTable {
        name: ObjectName,
        target: ObjectName,
        if_exists: bool,
    },
    RegisterTable {
        name: ObjectName,
        table_location: String,
        metadata_file_name: Option<String>,
        metadata_location: Option<String>,
    },
    UnregisterTable {
        name: ObjectName,
    },
    ShowCreateSchema {
        name: ObjectName,
    },
    ShowCreateTable {
        name: ObjectName,
    },
    CreateTable(CreateTableSqlCommand),
    AlterIcebergTable(AlterIcebergTableSqlCommand),
}

#[derive(Clone, Debug, PartialEq)]
pub struct CatalogCreateCommand {
    pub if_not_exists: bool,
    pub name: String,
    /// Exact connector from USING.
    pub connector_name: String,
    /// Already evaluated VARCHAR configuration facts, retaining original keys.
    pub properties: Vec<(String, String)>,
}

/// A literal value retained by administrative command syntax.
///
/// `Number` is an integer written without a type name. Every other numeric
/// form is `Typed`, so the owning product can tell `7` from `DECIMAL '7'` and
/// keeps decimal precision and scale until it validates the target type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommandLiteral {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Uuid([u8; 16]),
    Binary(Vec<u8>),
    /// A type name and its text, such as `DATE '2024-01-01'`. `1.50` arrives as
    /// DECIMAL and `1E0` as DOUBLE. The name is the original tag, so the owning
    /// product decides which types it accepts.
    Typed {
        type_name: String,
        value: String,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct LikeSource {
    pub table: ObjectName,
    /// The number of explicit columns preceding this clause. Equal offsets
    /// preserve adjacent LIKE clauses in their original order.
    pub after_columns: usize,
    pub including_properties: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CreateTableSqlCommand {
    pub policy: novarocks_connector_types::CreateOrReplacePolicy,
    pub name: ObjectName,
    pub likes: Vec<LikeSource>,
    pub specified_properties: std::collections::BTreeSet<String>,
    pub columns: Vec<TableColumnSqlCommand>,
    pub comment: Option<String>,
    pub properties: Vec<(String, novarocks_connector_types::DdlPropertyValue)>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TableColumnSqlCommand {
    pub name: String,
    pub data_type: SqlType,
    pub nullable: Option<bool>,
    pub default: Option<CommandLiteral>,
    pub comment: Option<CommandLiteral>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AlterIcebergTableSqlCommand {
    pub table: ObjectName,
    pub if_table_exists: bool,
    pub column_condition: novarocks_connector_types::ColumnCondition,
    pub action: IcebergTableSqlAction,
}

#[derive(Clone, Debug, PartialEq)]
pub enum IcebergTableSqlAction {
    Schema(IcebergSchemaSqlChange),
    Comment(String),
    RemoveComment,
    Reference(IcebergReferenceSqlAction),
}

#[derive(Clone, Debug, PartialEq)]
pub enum IcebergSchemaSqlChange {
    AddColumn {
        path: Vec<String>,
        data_type: SqlType,
        nullable: Option<bool>,
        default: Option<CommandLiteral>,
        position: ColumnPositionSql,
    },
    DropColumn {
        path: Vec<String>,
    },
    RenameColumn {
        from: Vec<String>,
        to: Vec<String>,
    },
    ModifyColumn {
        path: Vec<String>,
        data_type: SqlType,
    },
    AlterColumn {
        path: Vec<String>,
        action: IcebergColumnSqlAction,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnPositionSql {
    Default,
    First,
    After(Vec<String>),
    Before(Vec<String>),
}

#[derive(Clone, Debug, PartialEq)]
pub enum IcebergColumnSqlAction {
    Reorder(ColumnPositionSql),
    SetNullable(bool),
    Comment(CommandLiteral),
}

#[derive(Clone, Debug, PartialEq)]
pub enum IcebergReferenceSqlAction {
    Create {
        kind: IcebergReferenceKindSql,
        name: String,
        if_not_exists: bool,
        or_replace: bool,
        snapshot_id: Option<i64>,
    },
    Drop {
        kind: IcebergReferenceKindSql,
        name: String,
        if_exists: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IcebergReferenceKindSql {
    Branch,
    Tag,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StatisticsSqlCommand {
    AnalyzeTable {
        table: ObjectName,
        /// Absence selects all columns. An explicit empty list remains explicit.
        columns: Option<Vec<String>>,
    },
    ShowStats {
        table: ObjectName,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcedureArgumentModeSql {
    Empty,
    Positional,
    Named,
}
