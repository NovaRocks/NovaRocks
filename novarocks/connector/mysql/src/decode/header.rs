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

use crate::{Column, ColumnFlags as Flags, ColumnType::*, Failure, columns::BoundColumn};

/// An empty business projection is rendered by the relation builder as 1 AS c0.
pub(crate) fn check(columns: &[BoundColumn], actual: &[Column]) -> Result<(), Failure> {
    let ok = if columns.is_empty() {
        matches!(actual, [c] if c.name_ref()==b"c0" && matches!(c.column_type(),MYSQL_TYPE_LONG|MYSQL_TYPE_LONGLONG))
    } else {
        actual.len() == columns.len()
            && columns
                .iter()
                .zip(actual)
                .enumerate()
                .all(|(i, (bound, c))| {
                    c.name_ref() == format!("c{i}").as_bytes() && compatible(bound, c)
                })
    };
    if ok {
        Ok(())
    } else {
        Err(Failure::UnexpectedResult)
    }
}

fn compatible(bound: &BoundColumn, c: &Column) -> bool {
    let f = &bound.original;
    let ty = c.column_type();
    let flags = c.flags();
    let unsigned = f
        .declaration
        .split_ascii_whitespace()
        .any(|s| s.eq_ignore_ascii_case("unsigned"));
    let numeric = flags.contains(Flags::UNSIGNED_FLAG) == unsigned;
    let fraction = f.fractional == Some(c.decimals());
    let binary = c.character_set() == 63;
    let blob = matches!(
        ty,
        MYSQL_TYPE_TINY_BLOB | MYSQL_TYPE_BLOB | MYSQL_TYPE_MEDIUM_BLOB | MYSQL_TYPE_LONG_BLOB
    );
    let variable = matches!(ty, MYSQL_TYPE_VAR_STRING | MYSQL_TYPE_VARCHAR);
    use crate::columns::AggregateWire;
    if f.locator.is_some() {
        // CAST(... AS BINARY) may be reported as a string or a blob according
        // to the original width. The wire representation must remain binary.
        return binary && (variable || blob || ty == MYSQL_TYPE_STRING);
    }
    if let Some(wire) = f.aggregate {
        return match wire {
            AggregateWire::Count => ty == MYSQL_TYPE_LONGLONG,
            AggregateWire::Floating => ty == MYSQL_TYPE_DOUBLE,
            AggregateWire::IntegerSum
            | AggregateWire::DecimalSum
            | AggregateWire::DecimalAverage => {
                matches!(ty, MYSQL_TYPE_NEWDECIMAL | MYSQL_TYPE_DECIMAL)
                    && f.scale == Some(c.decimals())
            }
        };
    }
    match f.kind.as_str() {
        "bit" => {
            ty == MYSQL_TYPE_BIT
                && f.precision
                    .is_none_or(|n| u32::from(n) == c.column_length())
        }
        "tinyint" => ty == MYSQL_TYPE_TINY && numeric,
        "smallint" => ty == MYSQL_TYPE_SHORT && numeric,
        "mediumint" => ty == MYSQL_TYPE_INT24 && numeric,
        "int" | "integer" => ty == MYSQL_TYPE_LONG && numeric,
        "bigint" => ty == MYSQL_TYPE_LONGLONG && numeric,
        "float" => ty == MYSQL_TYPE_FLOAT,
        "double" => ty == MYSQL_TYPE_DOUBLE,
        "decimal" | "numeric" => {
            matches!(ty, MYSQL_TYPE_NEWDECIMAL | MYSQL_TYPE_DECIMAL)
                && numeric
                && f.scale == Some(c.decimals())
                && f.precision.is_some_and(|p| {
                    c.column_length()
                        == u32::from(p) + u32::from(!unsigned) + u32::from(c.decimals() != 0)
                })
        }
        "date" => ty == MYSQL_TYPE_DATE,
        "time" => ty == MYSQL_TYPE_TIME && fraction,
        "datetime" => ty == MYSQL_TYPE_DATETIME && fraction,
        "timestamp" => ty == MYSQL_TYPE_TIMESTAMP && fraction,
        "json" => ty == MYSQL_TYPE_JSON,
        "year" => ty == MYSQL_TYPE_YEAR,
        "enum" => {
            ty == MYSQL_TYPE_ENUM || (ty == MYSQL_TYPE_STRING && flags.contains(Flags::ENUM_FLAG))
        }
        "set" => {
            ty == MYSQL_TYPE_SET || (ty == MYSQL_TYPE_STRING && flags.contains(Flags::SET_FLAG))
        }
        "char" => {
            ty == MYSQL_TYPE_STRING
                && !binary
                && !flags.intersects(Flags::ENUM_FLAG | Flags::SET_FLAG)
        }
        "varchar" => variable && !binary,
        "text" | "tinytext" | "mediumtext" | "longtext" => blob && !binary,
        "binary" => ty == MYSQL_TYPE_STRING && binary && f.bytes == Some(c.column_length().into()),
        "varbinary" => variable && binary && f.bytes == Some(c.column_length().into()),
        "blob" | "tinyblob" | "mediumblob" | "longblob" => blob && binary,
        "geometry" | "point" | "linestring" | "polygon" | "multipoint" | "multilinestring"
        | "multipolygon" | "geometrycollection" => ty == MYSQL_TYPE_GEOMETRY,
        "vector" => ty == MYSQL_TYPE_VECTOR,
        _ => false,
    }
}
