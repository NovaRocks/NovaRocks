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

use super::{ConnectorError, ConnectorErrorKind, NestedField, PrimitiveType, Type, invalid};
use crate::iceberg::spec::{Literal, PrimitiveLiteral};

pub(super) fn promote_field(field: &mut NestedField, target: Type) -> Result<(), ConnectorError> {
    if *field.field_type == target {
        return Ok(());
    }
    let promotion = Promotion::resolve(&field.field_type, &target)?;
    // A missing historical column and an omitted new value have different
    // defaults. Neither may inherit the other, even when one is absent.
    let promote = |value: &Literal| promotion.literal(value, &field.name);
    let initial = field.initial_default.as_ref().map(promote).transpose()?;
    let write = field.write_default.as_ref().map(promote).transpose()?;
    field.initial_default = initial;
    field.write_default = write;
    *field.field_type = target;
    Ok(())
}

enum Promotion {
    Integer,
    Float,
    Date { units_per_day: i64 },
    Decimal,
}

impl Promotion {
    fn literal(&self, value: &Literal, name: &str) -> Result<Literal, ConnectorError> {
        use PrimitiveLiteral as P;
        match (self, value) {
            (Self::Integer, Literal::Primitive(P::Int(n))) => Ok(Literal::long(*n)),
            (Self::Float, Literal::Primitive(P::Float(n))) => Ok(Literal::double(n.0)),
            (Self::Decimal, Literal::Primitive(P::Int128(_))) => Ok(value.clone()),
            (Self::Date { units_per_day }, Literal::Primitive(P::Int(days))) => i64::from(*days)
                .checked_mul(*units_per_day)
                .map(Literal::timestamp)
                .ok_or_else(|| {
                    invalid(format!(
                        "Iceberg date default for {name} exceeds the target timestamp range"
                    ))
                }),
            _ => Err(invalid(format!(
                "Iceberg default for {name} does not match its source type"
            ))),
        }
    }

    fn resolve(current: &Type, target: &Type) -> Result<Self, ConnectorError> {
        match (current, target) {
            (Type::Primitive(PrimitiveType::Int), Type::Primitive(PrimitiveType::Long)) => {
                Ok(Self::Integer)
            }
            (Type::Primitive(PrimitiveType::Float), Type::Primitive(PrimitiveType::Double)) => {
                Ok(Self::Float)
            }
            (Type::Primitive(PrimitiveType::Date), Type::Primitive(PrimitiveType::Timestamp)) => {
                Ok(Self::Date {
                    units_per_day: 86_400_000_000,
                })
            }
            (Type::Primitive(PrimitiveType::Date), Type::Primitive(PrimitiveType::TimestampNs)) => {
                Ok(Self::Date {
                    units_per_day: 86_400_000_000_000,
                })
            }
            (
                Type::Primitive(PrimitiveType::Decimal {
                    precision: current_precision,
                    scale: current_scale,
                }),
                Type::Primitive(PrimitiveType::Decimal {
                    precision: target_precision,
                    scale: target_scale,
                }),
            ) => {
                if current_scale != target_scale {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::Unsupported,
                        format!(
                            "decimal scale change is not allowed (current decimal({current_precision},{current_scale}), new decimal({target_precision},{target_scale}))"
                        ),
                    ));
                }
                if target_precision <= current_precision {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::Unsupported,
                        format!(
                            "decimal precision must strictly increase (current decimal({current_precision},{current_scale}), new decimal({target_precision},{target_scale}))"
                        ),
                    ));
                }
                Ok(Self::Decimal)
            }
            _ => Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                format!("unsupported Iceberg type evolution from {current} to {target}"),
            )),
        }
    }
}

#[cfg(test)]
#[path = "promotion/tests.rs"]
mod tests;
