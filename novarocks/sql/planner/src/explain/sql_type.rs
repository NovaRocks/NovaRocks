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

//! Trino's JSON type identity is SQL syntax. In particular, type arguments do
//! not have the separator spaces used by diagnostic type displays.

use arrow::datatypes::{DataType, TimeUnit};
use novarocks_scalar_types::{FunctionValueType, ValueKind, ValueTypeRef};

use crate::analyze_error::AnalyzeError;
use crate::compiler::SqlCompileError;

pub(crate) fn render(ty: &FunctionValueType) -> Result<String, SqlCompileError> {
    let mut sql = String::new();
    append(ty.value_type(), &mut sql)?;
    Ok(sql)
}

fn append(ty: &ValueTypeRef, sql: &mut String) -> Result<(), SqlCompileError> {
    use DataType as D;
    use ValueKind as K;
    use std::fmt::Write;
    match ty.kind() {
        K::List(item) | K::FixedSizeList { item, .. } => {
            sql.push_str("array(");
            append(item, sql)?;
            sql.push(')');
        }
        K::Map { key, value } => {
            sql.push_str("map(");
            append(key, sql)?;
            sql.push(',');
            append(value, sql)?;
            sql.push(')');
        }
        K::Struct(fields) => {
            sql.push_str("row(");
            for (ordinal, field) in fields.iter().enumerate() {
                if ordinal != 0 {
                    sql.push(',');
                }
                if let Some(name) = field.row_name() {
                    sql.push('"');
                    for c in name.chars() {
                        if c == '"' {
                            sql.push('"');
                        }
                        sql.push(c);
                    }
                    sql.push_str("\" ");
                }
                append(field.value_type(), sql)?;
            }
            sql.push(')');
        }
        K::Scalar(D::Time32(unit) | D::Time64(unit)) => {
            write!(sql, "time({})", precision(*unit)).expect("writing to String");
        }
        K::Scalar(D::Timestamp(unit, zone)) => {
            write!(sql, "timestamp({})", precision(*unit)).expect("writing to String");
            if zone.is_some() {
                sql.push_str(" with time zone");
            }
        }
        K::Scalar(D::FixedSizeBinary(_)) => sql.push_str("varbinary"),
        K::Scalar(D::Date64) => sql.push_str("date"),
        K::Scalar(D::Decimal32(p, s) | D::Decimal64(p, s)) => {
            write!(sql, "decimal({p},{s})").expect("writing to String");
        }
        K::Scalar(
            D::Null
            | D::Boolean
            | D::Int8
            | D::Int16
            | D::Int32
            | D::Int64
            | D::Float32
            | D::Float64
            | D::Date32
            | D::Decimal128(..)
            | D::Decimal256(..),
        )
        | K::String
        | K::Binary
        | K::BoundedCharacter(_)
        | K::Nominal(_)
        | K::Temporal(_) => {
            novarocks_functions::signature::write_type_name(ty, sql, || {
                Ok::<_, SqlCompileError>(())
            })?;
        }
        K::Union(_) | K::Scalar(_) => {
            return Err(AnalyzeError::unsupported_query_shape(
                "EXPLAIN cannot display this SQL type",
                novarocks_sql_parser::SYNTHETIC,
            )
            .into());
        }
    }
    Ok(())
}

fn precision(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Field;
    use novarocks_scalar_types::{
        CharacterKind, CharacterType, TemporalPrecision, TemporalType, ValueLayout,
        ValueTypeStorageLifetime,
    };

    fn declared(kind: ValueKind, carrier: DataType) -> FunctionValueType {
        let storage = ValueTypeStorageLifetime::pure();
        FunctionValueType::try_from_value(
            ValueTypeRef::try_new(kind, false, storage.clone()).unwrap(),
            ValueLayout::try_new(&carrier, storage).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn shared_carriers_keep_their_declarations() {
        for (kind, width, expected) in [
            (CharacterKind::Char, 7, "char(7)"),
            (CharacterKind::Varchar, 32, "varchar(32)"),
        ] {
            let value = declared(
                ValueKind::BoundedCharacter(CharacterType::new(kind, width).unwrap()),
                DataType::Utf8,
            );
            assert_eq!(render(&value).unwrap(), expected);
        }
        let ty = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
        assert_eq!(
            render(&declared(ValueKind::Temporal(ty), ty.carrier())).unwrap(),
            "timestamp(12) with time zone"
        );
    }

    #[test]
    fn row_field_quotes_and_decimal_parameters_are_sql_syntax() {
        let ty = FunctionValueType::new(
            DataType::Struct(
                vec![
                    Field::new("a\"b", DataType::Decimal128(12, 2), false),
                    Field::new("name", DataType::Utf8View, true),
                ]
                .into(),
            ),
            false,
        );
        assert_eq!(
            render(&ty).unwrap(),
            r#"row("a""b" decimal(12,2),"name" varchar)"#
        );
    }
}
