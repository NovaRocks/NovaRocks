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

//! Resolve the same statement names for admission, authorization and execution.
use crate::session_error::{QueryServiceError, QueryServiceErrorKind};
use novarocks_catalog_types::naming::{
    TableIdentity, normalize_catalog_name, normalize_identifier,
};
use novarocks_sql::semantic::ObjectName;

pub const CROSS_CATALOG_MV_RENAME: &str =
    "Materialized View rename across catalogs is not supported";

pub fn resolve_mv_name(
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

/// A normalized Iceberg MV target identity.  Refresh planning and the domain
/// persistence paths share this value without acquiring query assembly state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaterializedViewTarget {
    pub catalog: String,
    pub namespace: String,
    pub table: String,
}

impl From<&TableIdentity> for MaterializedViewTarget {
    fn from(target: &TableIdentity) -> Self {
        Self {
            catalog: target.catalog.clone(),
            namespace: target.namespace.clone(),
            table: target.table.clone(),
        }
    }
}

/// Resolves the SQL-level MV name to its normalized Iceberg target identity.
pub fn resolve_refresh_target(
    current_catalog: Option<&str>,
    current_database: &str,
    name_parts: &[String],
) -> Result<MaterializedViewTarget, String> {
    let catalog = current_catalog.ok_or_else(|| {
        "REFRESH MATERIALIZED VIEW for an Iceberg MV requires current Iceberg catalog context"
            .to_string()
    })?;
    let (namespace, table) = resolve_mv_name(
        &ObjectName {
            parts: name_parts.to_vec(),
        },
        current_database,
    )?;
    Ok(MaterializedViewTarget {
        catalog: normalize_catalog_name(catalog)?,
        namespace,
        table,
    })
}

pub fn resolve_trino_target(
    name: &novarocks_sql_parser::ast::ObjectName,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<(Vec<String>, MaterializedViewTarget), QueryServiceError> {
    if name.parts.is_empty() {
        return Err(QueryServiceError::new(
            QueryServiceErrorKind::InvalidValue,
            "materialized view name must not be empty",
        ));
    }
    let parts: Vec<_> = name.parts.iter().map(|part| part.value.clone()).collect();
    let (catalog, local_parts) = match parts.as_slice() {
        [catalog, _, _] => (Some(catalog.as_str()), &parts[1..]),
        _ => (current_catalog, parts.as_slice()),
    };
    let target = resolve_refresh_target(catalog, current_database, local_parts)
        .map_err(|error| QueryServiceError::new(QueryServiceErrorKind::InvalidValue, error))?;
    Ok((parts, target))
}

#[cfg(novarocks_dev_controls)]
pub const DOCUMENT_EXPIRY: &str = "novarocks_mv_document_expiry";
#[cfg(novarocks_dev_controls)]
pub const STATELESS_REBUILD: &str = "novarocks_imv_stateless_rebuild";
#[cfg(novarocks_dev_controls)]
pub fn is_document_expiry(name: &novarocks_sql_parser::ast::ObjectName) -> bool {
    name.parts
        .last()
        .is_some_and(|part| part.value.eq_ignore_ascii_case(DOCUMENT_EXPIRY))
}

pub fn owns_typed_call(_name: &novarocks_sql_parser::ast::ObjectName) -> bool {
    #[cfg(novarocks_dev_controls)]
    {
        is_document_expiry(_name)
            || _name
                .parts
                .last()
                .is_some_and(|part| part.value.eq_ignore_ascii_case(STATELESS_REBUILD))
    }
    #[cfg(not(novarocks_dev_controls))]
    false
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
