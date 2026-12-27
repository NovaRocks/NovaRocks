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

//! Render a bound SQL type, including nested names, temporal precision and qualifiers.

use arrow_schema::DataType;
use novarocks_scalar_types::{CharacterKind, TemporalType, ValueKind, ValueTypeRef};
use std::fmt::Write;

pub fn render_value_type(ty: &crate::FunctionValueType) -> String {
    let mut output = String::new();
    let Ok(()) = write_type_name(ty.value_type(), &mut output, || {
        Ok::<_, std::convert::Infallible>(())
    });
    output
}

/// Visit every nested declaration and quoted identifier under caller control.
pub fn write_type_name<E>(
    declaration: &ValueTypeRef,
    output: &mut String,
    mut observe: impl FnMut() -> Result<(), E>,
) -> Result<(), E> {
    append_type_name(declaration, output, &mut observe)
}

fn append_type_name<E>(
    declaration: &ValueTypeRef,
    output: &mut String,
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<(), E> {
    observe()?;
    match declaration.kind() {
        ValueKind::Scalar(carrier) => match carrier {
            DataType::Null => output.push_str("unknown"),
            DataType::Boolean => output.push_str("boolean"),
            DataType::Int8 => output.push_str("tinyint"),
            DataType::Int16 => output.push_str("smallint"),
            DataType::Int32 => output.push_str("integer"),
            DataType::Int64 => output.push_str("bigint"),
            DataType::Float32 => output.push_str("real"),
            DataType::Float64 => output.push_str("double"),
            DataType::Date32 => output.push_str("date"),
            DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
                write!(output, "decimal({precision},{scale})").expect("writing to String");
            }
            other => output.push_str(&other.to_string().to_ascii_lowercase()),
        },
        ValueKind::String => output.push_str("varchar"),
        ValueKind::BoundedCharacter(character) => {
            let kind = match character.kind() {
                CharacterKind::Char => "char",
                CharacterKind::Varchar => "varchar",
            };
            write!(output, "{kind}({})", character.length()).expect("writing to String");
        }
        ValueKind::Binary => output.push_str("varbinary"),
        ValueKind::Nominal(novarocks_scalar_types::ValueLogicalType::JsonPath) => {
            output.push_str("JsonPath")
        }
        ValueKind::Nominal(novarocks_scalar_types::ValueLogicalType::HyperLogLog) => {
            output.push_str("HyperLogLog")
        }
        ValueKind::Nominal(logical) => output.push_str(
            logical
                .metadata_value()
                .expect("ValueTypeRef excludes nominal Physical"),
        ),
        ValueKind::Temporal(temporal) => output.push_str(&temporal_name(*temporal)),
        ValueKind::List(item) | ValueKind::FixedSizeList { item, .. } => {
            output.push_str("array(");
            append_type_name(item, output, observe)?;
            output.push(')');
        }
        ValueKind::Struct(fields) => {
            output.push_str("row(");
            for (ordinal, field) in fields.iter().enumerate() {
                if ordinal > 0 {
                    output.push_str(", ");
                }
                if !field.name().is_empty() {
                    output.push('"');
                    for character in field.name().chars() {
                        observe()?;
                        output.push(character);
                        if character == '"' {
                            output.push('"');
                        }
                    }
                    output.push_str("\" ");
                }
                append_type_name(field.value_type(), output, observe)?;
            }
            output.push(')');
        }
        ValueKind::Map { key, value } => {
            output.push_str("map(");
            append_type_name(key, output, observe)?;
            output.push_str(", ");
            append_type_name(value, output, observe)?;
            output.push(')');
        }
        ValueKind::Union(fields) => {
            output.push_str("union(");
            for (ordinal, field) in fields.iter().enumerate() {
                if ordinal > 0 {
                    output.push_str(", ");
                }
                append_type_name(field.field.value_type(), output, observe)?;
            }
            output.push(')');
        }
    }
    Ok(())
}

pub(super) fn temporal_name(temporal: TemporalType) -> String {
    let precision = temporal.precision().digits();
    match temporal {
        TemporalType::Time(_) => format!("time({precision})"),
        TemporalType::TimeWithTimeZone(_) => format!("time({precision}) with time zone"),
        TemporalType::Timestamp(_) => format!("timestamp({precision})"),
        TemporalType::TimestampWithTimeZone(_) => {
            format!("timestamp({precision}) with time zone")
        }
        TemporalType::Interval(qualifier) => {
            use novarocks_scalar_types::IntervalField;
            let field = |kind| match kind {
                IntervalField::Year => "year",
                IntervalField::Month => "month",
                IntervalField::Day => "day",
                IntervalField::Hour => "hour",
                IntervalField::Minute => "minute",
                IntervalField::Second => "second",
            };
            let start = qualifier.start();
            let end = qualifier.end();
            let leading = qualifier.leading_precision();
            let fractional = qualifier.fractional_precision().digits();
            let start_name = field(start);
            let end_name = field(end);
            match (start, end) {
                (IntervalField::Second, IntervalField::Second) => {
                    format!("interval second({leading}, {fractional})")
                }
                (start, end) if start == end => format!("interval {start_name}({leading})"),
                (_, IntervalField::Second) => {
                    format!("interval {start_name}({leading}) to second({fractional})")
                }
                _ => format!("interval {start_name}({leading}) to {end_name}"),
            }
        }
    }
}
