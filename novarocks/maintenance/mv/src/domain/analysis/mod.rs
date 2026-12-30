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

//! Materialized-view query-analysis vocabulary and pure staged contract.

pub mod refresh_property;

use novarocks_sql::planning::mv::{SqlMvOutputColumnFacts, SqlResolvedMvRefreshInput};
use novarocks_sql::semantic::TableColumnDef;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ResolvedTableRef {
    Iceberg {
        catalog: String,
        namespace: String,
        table: String,
    },
    Unsupported {
        display_name: String,
    },
}

#[derive(Clone, Debug)]
pub struct MvAnalysis {
    pub(crate) resolved_refs: Vec<ResolvedTableRef>,
    pub output_columns: Vec<SqlMvOutputColumnFacts>,
    /// Opaque SQL-owned carrier for refresh-property planning. Core retains it
    /// only to hand it back to SQL; it cannot inspect the analyzer tree.
    pub refresh_input: SqlResolvedMvRefreshInput,
    /// Reads made by the definition, for the caller to authorize.
    pub(crate) access: Box<[novarocks_sql::compiler::AccessRecord]>,
    pub(crate) references: novarocks_sql::compiler::StatementReferences,
}

pub(crate) fn output_column_to_table_column(
    column: &SqlMvOutputColumnFacts,
) -> Result<TableColumnDef, String> {
    Ok(TableColumnDef {
        comment: None,
        name: column.name.clone(),
        data_type: novarocks_sql::column_value_type::sql_type_from_value_type(&column.value_type)
            .map_err(|error| error.to_string())?,
        nullable: true,
        default: None,
    })
}
