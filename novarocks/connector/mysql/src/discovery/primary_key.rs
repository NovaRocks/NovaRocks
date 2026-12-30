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

//! Locate the old row using a separate projection of the physical key.
//! The business projection may have rounded a decimal or mapped a date to NULL.
use super::{
    Binding, ColumnFacts, DataType, Error, Field, FunctionValueType, Kind, Result,
    ValueLogicalType, invalid,
};
use crate::{Dialect, MySql};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

fn unsupported() -> Error {
    Error::new(
        Kind::Unsupported,
        "MySQL row mutation requires a complete, lossless primary key",
    )
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PrimaryKey {
    pub(crate) name: String,
    remote: String,
    comparison: Comparison,
}

#[derive(Clone, Serialize, Deserialize)]
enum Comparison {
    Signed,
    Unsigned,
    Decimal(u8, u8),
    Binary,
    Character { charset: String, collation: String },
    Temporal,
}

impl PrimaryKey {
    pub(crate) fn field(&self) -> Field {
        Field::new(&self.name, DataType::BinaryView, false)
    }

    pub(crate) fn execution_type(&self) -> Result<FunctionValueType> {
        FunctionValueType::try_with_logical_type(
            DataType::BinaryView,
            false,
            ValueLogicalType::Physical,
        )
        .map_err(|_| invalid())
    }

    pub(crate) fn projection(&self, ordinal: u32) -> ColumnFacts {
        ColumnFacts {
            aggregate: None,
            is_view: false,
            name: self.name.clone(),
            ordinal,
            kind: "varbinary".into(),
            declaration: "varbinary".into(),
            precision: None,
            scale: None,
            fractional: None,
            characters: None,
            bytes: None,
            collation: None,
            nullable: false,
            comment: None,
            primary_key_ordinal: None,
            locator: Some(self.remote.clone()),
        }
    }

    /// One binary protocol parameter, in the same order as the hidden columns.
    /// Cast the parameter before comparing numeric keys: MySQL can otherwise
    /// coerce a number and a byte string to DOUBLE, losing significant digits.
    pub(crate) fn predicate(&self) -> String {
        let column = MySql::quote(&self.remote);
        let parameter = match &self.comparison {
            Comparison::Signed => "CAST(? AS SIGNED)".to_owned(),
            Comparison::Unsigned => "CAST(? AS UNSIGNED)".to_owned(),
            Comparison::Decimal(precision, scale) => {
                format!("CAST(? AS DECIMAL({precision},{scale}))")
            }
            Comparison::Binary => "CAST(? AS BINARY)".to_owned(),
            // CONVERT alone would assign the character set's default collation.
            Comparison::Character { charset, collation } => format!(
                "CONVERT(CAST(? AS BINARY) USING {}) COLLATE {}",
                MySql::quote(charset),
                MySql::quote(collation)
            ),
            // Comparing the exact server rendering also permits a zero date
            // without parsing an invalid temporal literal under strict mode.
            Comparison::Temporal => return format!("CAST({column} AS BINARY) = CAST(? AS BINARY)"),
        };
        format!("{column} = {parameter}")
    }
}

impl Comparison {
    fn for_column(c: &ColumnFacts) -> Result<Self> {
        match c.kind.as_str() {
            "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" => {
                if c.declaration
                    .split_ascii_whitespace()
                    .any(|s| s.eq_ignore_ascii_case("unsigned"))
                {
                    Ok(Self::Unsigned)
                } else {
                    Ok(Self::Signed)
                }
            }
            "decimal" | "numeric" => Ok(Self::Decimal(
                c.precision.ok_or_else(invalid)?,
                c.scale.ok_or_else(invalid)?,
            )),
            "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
                Ok(Self::Binary)
            }
            "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => {
                let collation = c.collation.as_deref().ok_or_else(unsupported)?;
                let (charset, _) = collation.split_once('_').ok_or_else(unsupported)?;
                Ok(Self::Character {
                    charset: charset.to_owned(),
                    collation: collation.to_owned(),
                })
            }
            "date" | "time" | "datetime" | "timestamp" => Ok(Self::Temporal),
            _ => Err(unsupported()),
        }
    }
}

impl Binding {
    pub(crate) fn primary_key(&self) -> Result<Vec<PrimaryKey>> {
        let mut keys = self
            .raw
            .iter()
            .filter_map(|column| Some((column.primary_key_ordinal?, column)))
            .collect::<Vec<_>>();
        if self.query.is_some() || keys.is_empty() {
            return Err(unsupported());
        }
        keys.sort_unstable_by_key(|(position, _)| *position);
        let mut reserved = self
            .raw
            .iter()
            .map(|column| column.output_name(false))
            .collect::<BTreeSet<_>>();
        reserved.insert(self.row_count.to_string());
        keys.into_iter()
            .enumerate()
            .map(|(index, (position, c))| {
                if c.is_view
                    || c.nullable
                    || position as usize != index + 1
                    || !self
                        .columns
                        .iter()
                        .any(|bound| bound.original.ordinal == c.ordinal)
                {
                    return Err(unsupported());
                }
                let mut name = format!("$mysql_key_{position}");
                while !reserved.insert(name.clone()) {
                    name.push('_');
                }
                Ok(PrimaryKey {
                    name,
                    remote: c.name.clone(),
                    comparison: Comparison::for_column(c)?,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::tests::column;

    #[test]
    fn character_keys_use_the_column_collation_and_floating_keys_fail_closed() {
        let mut c = column("varchar", "varchar(32)");
        c.collation = Some("utf8mb4_general_ci".into());
        let key = PrimaryKey {
            name: "$mysql_key_1".into(),
            remote: "code".into(),
            comparison: Comparison::for_column(&c).unwrap(),
        };
        assert_eq!(
            key.predicate(),
            "`code` = CONVERT(CAST(? AS BINARY) USING `utf8mb4`) COLLATE `utf8mb4_general_ci`"
        );
        c.collation = None;
        assert!(Comparison::for_column(&c).is_err());
        for kind in ["float", "double"] {
            assert!(Comparison::for_column(&column(kind, kind)).is_err());
        }
    }
}
