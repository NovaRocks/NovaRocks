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

//! Prepared output is authoritative. Never sample a row to infer a type.
use crate::{Column, ColumnFlags as Flags, ColumnType::*, columns::ColumnFacts};
use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind as Kind};
use novarocks_relational::Sql;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeQuery {
    sql: String,
    positional_labels: Option<Vec<String>>,
}
impl NativeQuery {
    pub(crate) fn new(sql: String, header: &[Column]) -> Self {
        let labels = header
            .iter()
            .map(|c| c.name_str().into_owned())
            .collect::<Vec<_>>();
        let mut seen = std::collections::BTreeSet::new();
        let positional = labels
            .iter()
            .any(|name| name.is_empty() || !seen.insert(name.to_lowercase()));
        Self {
            sql,
            positional_labels: positional.then_some(labels),
        }
    }

    /// A derived column list masks source names. Check that exceptional
    /// case against the original labels without executing the query.
    pub(crate) async fn verify_labels(&self, read: &mut crate::Read) -> Result<(), Error> {
        if let Some(names) = &self.positional_labels {
            let columns = read
                .describe_in_place(&self.sql)
                .await
                .map_err(crate::metadata::remote)?;
            if columns
                .iter()
                .map(Column::name_ref)
                .ne(names.iter().map(|n| n.as_bytes()))
            {
                return Err(Error::new(
                    Kind::InvalidRequest,
                    "MySQL query output labels changed",
                ));
            }
        }
        Ok(())
    }
    pub(crate) fn project(
        &self,
        columns: &[ColumnFacts],
    ) -> Result<(String, Vec<crate::Bind>), Error> {
        use crate::{Dialect, MySql};
        let Some(labels) = &self.positional_labels else {
            // A name continues to identify its column when SELECT * is reordered.
            let items = columns
                .iter()
                .map(|c| Sql::text(format!("t0.{}", MySql::quote(&c.name))));
            return Ok(Sql::select(items, Sql::text(&self.sql).derived(0)).finish());
        };
        let mut items = Vec::with_capacity(columns.len());
        for c in columns {
            let index = (c.ordinal as usize)
                .checked_sub(1)
                .filter(|i| *i < labels.len())
                .ok_or_else(unsupported)?;
            items.push(Sql::text(format!("t.c{index}")));
        }
        let from = Sql::text(&self.sql).with_column_aliases(labels.len());
        Ok(Sql::select(items, from).finish())
    }
}
pub(crate) fn check_header(
    columns: &[crate::columns::BoundColumn],
    actual: &[Column],
) -> Result<(), crate::Failure> {
    crate::decode::header::check(columns, actual)?;
    for (bound, wire) in columns.iter().zip(actual) {
        let original = &bound.original;
        if (!original.nullable && !wire.flags().contains(Flags::NOT_NULL_FLAG))
            || original.characters.is_some()
                && (original.bytes != Some(u64::from(wire.column_length()))
                    || original.collation.as_deref()
                        != Some(format!("mysql:{}", wire.character_set()).as_str()))
        {
            return Err(crate::Failure::UnexpectedResult);
        }
    }
    Ok(())
}
fn unsupported() -> Error {
    Error::new(Kind::Unsupported, "Cannot map MySQL prepared query output")
}
fn charset_width(id: u16) -> Option<u64> {
    // ColumnDefinition41 reports byte lengths in the result character set.
    match id {
        45 | 46 | 224..=247 | 255..=271 | 273..=275 | 277..=294 | 296..=298 | 300 | 303..=323 => {
            Some(4)
        }
        33 | 83 | 192..=215 => Some(3),
        8 | 11 | 47 | 65 => Some(1),
        _ => None,
    }
}
pub(crate) fn describe(c: &Column, index: usize) -> Result<ColumnFacts, Error> {
    let mut precision = None;
    let mut scale = None;
    let mut fractional = None;
    let mut characters = None;
    let mut collation = None;
    let length = c.column_length();
    let binary = c.character_set() == 63;
    let unsigned = c.flags().contains(Flags::UNSIGNED_FLAG);
    let kind = match c.column_type() {
        MYSQL_TYPE_TINY => "tinyint",
        MYSQL_TYPE_SHORT => "smallint",
        MYSQL_TYPE_LONG => "int",
        MYSQL_TYPE_INT24 => "mediumint",
        MYSQL_TYPE_LONGLONG => "bigint",
        MYSQL_TYPE_FLOAT => "float",
        MYSQL_TYPE_DOUBLE => "double",
        MYSQL_TYPE_DECIMAL | MYSQL_TYPE_NEWDECIMAL => {
            let digits = length
                .checked_sub(u32::from(!unsigned) + u32::from(c.decimals() != 0))
                .ok_or_else(unsupported)?;
            precision = Some(u8::try_from(digits).map_err(|_| unsupported())?);
            scale = Some(c.decimals());
            "decimal"
        }
        MYSQL_TYPE_BIT => {
            precision = Some(u8::try_from(length).map_err(|_| unsupported())?);
            "bit"
        }
        MYSQL_TYPE_DATE => "date",
        MYSQL_TYPE_TIME => {
            fractional = Some(c.decimals());
            "time"
        }
        MYSQL_TYPE_DATETIME => {
            fractional = Some(c.decimals());
            "datetime"
        }
        MYSQL_TYPE_TIMESTAMP => {
            fractional = Some(c.decimals());
            "timestamp"
        }
        MYSQL_TYPE_YEAR => "year",
        MYSQL_TYPE_JSON => "json",
        MYSQL_TYPE_GEOMETRY => "geometry",
        MYSQL_TYPE_STRING if c.flags().contains(Flags::ENUM_FLAG) => "enum",
        MYSQL_TYPE_STRING if c.flags().contains(Flags::SET_FLAG) => "set",
        MYSQL_TYPE_ENUM => "enum",
        MYSQL_TYPE_SET => "set",
        MYSQL_TYPE_STRING => {
            if binary {
                "binary"
            } else {
                "char"
            }
        }
        MYSQL_TYPE_VARCHAR | MYSQL_TYPE_VAR_STRING => {
            if binary {
                "varbinary"
            } else {
                "varchar"
            }
        }
        MYSQL_TYPE_BLOB | MYSQL_TYPE_LONG_BLOB | MYSQL_TYPE_TINY_BLOB | MYSQL_TYPE_MEDIUM_BLOB => {
            if binary {
                "blob"
            } else {
                "text"
            }
        }
        _ => return Err(unsupported()),
    };
    if matches!(kind, "varchar" | "char" | "text" | "enum" | "set") {
        let width = charset_width(c.character_set()).ok_or_else(unsupported)?;
        characters = Some(u64::from(length) / width);
        collation = Some(format!("mysql:{}", c.character_set()));
    }
    let declaration = if kind == "bit" {
        format!("bit({length})")
    } else if unsigned {
        format!("{kind} unsigned")
    } else {
        kind.into()
    };
    Ok(ColumnFacts {
        aggregate: None,
        is_view: false,
        name: std::str::from_utf8(c.name_ref())
            .map_err(|_| unsupported())?
            .to_owned(),
        ordinal: u32::try_from(index + 1).map_err(|_| unsupported())?,
        kind: kind.into(),
        declaration,
        precision,
        scale,
        fractional,
        characters,
        bytes: Some(length.into()),
        collation,
        nullable: !c.flags().contains(Flags::NOT_NULL_FLAG),
        comment: None,
        primary_key_ordinal: None,
        locator: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_sql_preserves_label_case_and_checks_empty_result_width() {
        let c = Column::new(MYSQL_TYPE_VAR_STRING)
            .with_name(b"MixedCase")
            .with_character_set(45)
            .with_column_length(80);
        let f = describe(&c, 0).unwrap();
        assert_eq!(f.output_name(true), "MixedCase");
        assert_eq!(f.output_name(false), "mixedcase");
        let column = f
            .bind(
                crate::config::tests::parse(&[]).unwrap().types,
                &Default::default(),
                false,
            )
            .unwrap()
            .unwrap();
        let actual = c.with_name(b"c0");
        check_header(std::slice::from_ref(&column), std::slice::from_ref(&actual)).unwrap();
        assert!(check_header(&[column], &[actual.with_column_length(120)]).is_err())
    }
    #[test]
    fn native_sql_preserves_sign_precision_and_character_units() {
        let text = Column::new(MYSQL_TYPE_BLOB)
            .with_character_set(255)
            .with_name(b"order_ids")
            .with_column_length(1024);
        let f = describe(&text, 0).unwrap();
        assert_eq!(
            (f.kind.as_str(), f.characters, f.ordinal),
            ("text", Some(256), 1)
        );
        assert_eq!(
            describe(&text.clone().with_character_set(63), 0)
                .unwrap()
                .kind,
            "blob"
        );
        assert!(describe(&text.with_character_set(0), 0).is_err());
        let signed = Column::new(MYSQL_TYPE_NEWDECIMAL)
            .with_column_length(12)
            .with_decimals(2);
        assert_eq!(describe(&signed, 0).unwrap().precision, Some(10));
        let unsigned = signed.with_flags(Flags::UNSIGNED_FLAG | Flags::NOT_NULL_FLAG);
        let f = describe(&unsigned, 0).unwrap();
        assert_eq!(
            (f.precision, f.scale, f.nullable),
            (Some(11), Some(2), false)
        );
        assert!(describe(&unsigned.with_column_length(0), 0).is_err());
        assert!(describe(&Column::new(MYSQL_TYPE_NULL), 0).is_err());
    }
    #[test]
    fn native_sql_uses_original_labels_when_select_star_is_reordered() {
        let c = Column::new(MYSQL_TYPE_LONG).with_name(b"a`b");
        let q = NativeQuery::new(
            "SELECT * FROM data".into(),
            &[c.clone(), c.clone().with_name(b"other")],
        );
        let (sql, _) = q.project(&[describe(&c, 0).unwrap()]).unwrap();
        assert_eq!(
            sql,
            "SELECT t0.`a``b` AS c0 FROM (SELECT * FROM data\n) AS t0"
        );
    }
    #[test]
    fn native_sql_uses_full_derived_width_for_pruned_reordered_and_empty_outputs() {
        let c = Column::new(MYSQL_TYPE_LONG).with_name(b"a");
        let query = NativeQuery::new(
            "SELECT 12 AS a, 42 AS a -- comment".into(),
            &[c.clone(), c.clone()],
        );
        let a = describe(&c, 0).unwrap();
        let b = describe(&c, 1).unwrap();
        let (sql, params) = query.project(&[b.clone(), a, b]).unwrap();
        assert_eq!(
            sql,
            "SELECT t.c1 AS c0, t.c0 AS c1, t.c1 AS c2 FROM (SELECT 12 AS a, 42 AS a -- comment\n) AS t(c0, c1)"
        );
        assert!(params.is_empty());
        assert!(
            query
                .project(&[])
                .unwrap()
                .0
                .starts_with("SELECT 1 AS c0 FROM (")
        );
        assert!(query.project(&[describe(&c, 2).unwrap()]).is_err());
    }
}
