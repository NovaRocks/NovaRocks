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

//! SQL generated from a typed DDL command. Names here are remote identifiers.
use super::{invalid, unsupported};
use crate::{Dialect, MySql};
use novarocks_connector_types::{
    ConnectorColumnDefinition as Column, ConnectorColumnPosition as Position,
    ConnectorDataType as Data, ConnectorError, ConnectorSchemaChange as Change, DdlPropertyValue,
};
use novarocks_scalar_types::{CharacterKind, TemporalType};
use std::sync::Arc;

pub(super) fn qualified(schema: &str, name: &str) -> String {
    format!("{}.{}", MySql::quote(schema), MySql::quote(name))
}

pub(super) fn comment_literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

fn data_type(data: &Data) -> Result<String, ConnectorError> {
    Ok(match data {
        Data::Boolean => "BOOLEAN",
        Data::TinyInt => "TINYINT",
        Data::SmallInt => "SMALLINT",
        Data::Int => "INTEGER",
        Data::BigInt => "BIGINT",
        Data::Float => "FLOAT",
        Data::Double => "DOUBLE PRECISION",
        Data::Decimal { precision, scale }
            if *scale >= 0 && *scale <= 30 && (*scale as u8) <= *precision =>
        {
            return Ok(format!("DECIMAL({precision},{scale})"));
        }
        Data::String => "LONGTEXT",
        Data::BoundedCharacter(c) if c.kind() == CharacterKind::Char => {
            if c.length() > 255 {
                return Err(unsupported("MySQL CHAR cannot exceed 255 characters"));
            }
            return Ok(format!("CHAR({})", c.length()));
        }
        Data::BoundedCharacter(c) => match c.length() {
            ..=255 => "TINYTEXT",
            256..=65_535 => "TEXT",
            65_536..=16_777_215 => "MEDIUMTEXT",
            _ => "LONGTEXT",
        },
        Data::Binary => "MEDIUMBLOB",
        Data::Json => "JSON",
        Data::Date => "DATE",
        Data::DateTime | Data::DateTimeNs => "DATETIME(6)",
        Data::Time => "TIME(6)",
        Data::Temporal(t) => {
            let kind = match t {
                TemporalType::Time(_) => "TIME",
                TemporalType::Timestamp(_) => "DATETIME",
                TemporalType::TimestampWithTimeZone(_) => "TIMESTAMP",
                _ => return Err(unsupported("Unsupported temporal type for a MySQL column")),
            };
            return Ok(format!("{kind}({})", t.precision().digits().min(6)));
        }
        _ => return Err(unsupported("Unsupported column type for MySQL")),
    }
    .to_owned())
}

fn definition(column: &Column) -> Result<String, ConnectorError> {
    if column.comment.is_some() {
        return Err(unsupported("MySQL column comments are not supported"));
    }
    if column.default.is_some() {
        return Err(unsupported(
            "MySQL column defaults cannot be specified through the connector",
        ));
    }
    Ok(format!(
        "{} {} {}",
        MySql::quote(&column.name),
        data_type(&column.data_type)?,
        if column.nullable { "NULL" } else { "NOT NULL" }
    ))
}

pub(crate) fn create_table_sql(
    schema: &str,
    table: &str,
    columns: &[Column],
    properties: &[(Arc<str>, DdlPropertyValue)],
    comment: Option<&str>,
) -> Result<String, ConnectorError> {
    let mut parts = columns
        .iter()
        .map(definition)
        .collect::<Result<Vec<_>, _>>()?;
    if let [(name, DdlPropertyValue::ArrayVarchar(keys))] = properties
        && name.as_ref() == "primary_key"
    {
        let mut identifiers = Vec::new();
        for key in keys {
            let key = key
                .as_deref()
                .ok_or_else(|| invalid("MySQL primary_key contains NULL"))?;
            let column = columns
                .iter()
                .find(|column| column.name.as_ref() == key)
                .ok_or_else(|| {
                    invalid("Column specified in property 'primary_key' does not exist in table")
                })?;
            if column.nullable {
                return Err(unsupported("Primary key must be NOT NULL in MySQL"));
            }
            identifiers.push(MySql::quote(key));
        }
        if !identifiers.is_empty() {
            parts.push(format!("PRIMARY KEY ({})", identifiers.join(", ")));
        }
    } else if !properties.is_empty() {
        return Err(invalid("Expected a MySQL primary_key array"));
    }
    Ok(format!(
        "CREATE TABLE {} ({}) COMMENT {}",
        qualified(schema, table),
        parts.join(", "),
        comment_literal(comment.unwrap_or_default())
    ))
}

pub(super) fn alter_sql(name: &str, changes: &[Change]) -> Result<String, ConnectorError> {
    let suffix = match changes {
        [
            Change::AddColumn {
                parent,
                column,
                position,
            },
        ] if parent.segments.is_empty() => {
            let position = match position {
                Position::Default => String::new(),
                Position::First => " FIRST".to_string(),
                Position::After { column } => format!(" AFTER {}", MySql::quote(column)),
                Position::Before { .. } => {
                    return Err(unsupported(
                        "MySQL cannot add a column BEFORE another column",
                    ));
                }
            };
            format!("ADD COLUMN {}{position}", definition(column)?)
        }
        [Change::DropColumn { path }] if path.segments.len() == 1 => {
            format!("DROP COLUMN {}", MySql::quote(&path.segments[0]))
        }
        [Change::RenameColumn { path, to }] if path.segments.len() == 1 => {
            format!(
                "RENAME COLUMN {} TO {}",
                MySql::quote(&path.segments[0]),
                MySql::quote(to)
            )
        }
        _ => return Err(unsupported("Unsupported MySQL column alteration")),
    };
    Ok(format!("ALTER TABLE {name} {suffix}"))
}
