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

use novarocks_catalog_types::naming::{normalize_catalog_name, normalize_identifier};
use novarocks_sql::planning::mv::{SqlMvOutputColumnFacts, SqlResolvedMvRefreshInput};
use novarocks_sql::semantic::{ObjectName, TableColumnDef};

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
}

pub(crate) fn resolve_mv_name(
    name: &ObjectName,
    current_database: &str,
) -> Result<(String, String), String> {
    match name.parts.as_slice() {
        [table] => Ok((
            normalize_identifier(current_database)?,
            normalize_identifier(table)?,
        )),
        [database, table] => Ok((
            normalize_identifier(database)?,
            normalize_identifier(table)?,
        )),
        [catalog, database, table] => {
            let catalog = normalize_catalog_name(catalog)?;
            if catalog != "default_catalog" {
                return Err(format!(
                    "materialized view name catalog must be `default_catalog`, got `{catalog}`"
                ));
            }
            Ok((
                normalize_identifier(database)?,
                normalize_identifier(table)?,
            ))
        }
        _ => Err(format!(
            "materialized view name must be `<name>`, `<db>.<name>`, or `default_catalog.<db>.<name>`; got `{}`",
            name.parts.join(".")
        )),
    }
}

pub(crate) fn output_column_to_table_column(
    column: &SqlMvOutputColumnFacts,
) -> Result<TableColumnDef, String> {
    Ok(TableColumnDef {
        name: column.name.clone(),
        data_type: novarocks_sql::column_value_type::sql_type_from_value_type(&column.value_type)
            .map_err(|error| error.to_string())?,
        nullable: true,
        default: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_mv_name_accepts_supported_forms_and_rejects_non_default_catalog() {
        assert_eq!(
            resolve_mv_name(
                &novarocks_sql::semantic::ObjectName {
                    parts: vec!["Orders".to_string()],
                },
                "Sales",
            ),
            Ok(("sales".to_string(), "orders".to_string()))
        );
        assert_eq!(
            resolve_mv_name(
                &novarocks_sql::semantic::ObjectName {
                    parts: vec!["Marketing".to_string(), "Orders".to_string()],
                },
                "Sales",
            ),
            Ok(("marketing".to_string(), "orders".to_string()))
        );
        assert_eq!(
            resolve_mv_name(
                &novarocks_sql::semantic::ObjectName {
                    parts: vec![
                        "default_catalog".to_string(),
                        "Marketing".to_string(),
                        "Orders".to_string(),
                    ],
                },
                "Sales",
            ),
            Ok(("marketing".to_string(), "orders".to_string()))
        );
        assert_eq!(
            resolve_mv_name(
                &novarocks_sql::semantic::ObjectName {
                    parts: vec![
                        "ice".to_string(),
                        "Marketing".to_string(),
                        "Orders".to_string(),
                    ],
                },
                "Sales",
            ),
            Err("materialized view name catalog must be `default_catalog`, got `ice`".to_string())
        );
    }
}
