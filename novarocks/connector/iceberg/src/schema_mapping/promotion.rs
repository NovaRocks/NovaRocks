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

use super::date_promotion::DatePromotion;
use crate::iceberg::spec::{
    FormatVersion, Literal, NestedField, PrimitiveLiteral, PrimitiveType, Type,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

fn invalid(message: String) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

/// A missing value is read in the receiving field's units. The writer
/// default has no effect on the interpretation of an existing file.
pub(crate) fn same_initial_default(
    version: FormatVersion,
    old: &NestedField,
    new: &NestedField,
) -> Result<bool, ConnectorError> {
    match (&old.initial_default, &new.initial_default) {
        (None, None) => Ok(true),
        (Some(left), Some(right)) if old.field_type == new.field_type => Ok(left == right),
        (Some(left), Some(right)) => {
            if let (Type::Primitive(from), Type::Primitive(to)) =
                (old.field_type.as_ref(), new.field_type.as_ref())
                && let Some(unit) = DatePromotion::bind(version, from, to)
            {
                let Literal::Primitive(PrimitiveLiteral::Int(days)) = left else {
                    return Err(invalid(format!("Invalid DATE default for {}", old.name)));
                };
                return Ok(unit
                    .midnight(*days)
                    .is_some_and(|ticks| Literal::timestamp(ticks) == *right));
            }
            let conversion = Promotion::resolve(&old.field_type, &new.field_type)?;
            Ok(&conversion.literal(left, &old.name)? == right)
        }
        _ => Ok(false),
    }
}

pub(crate) fn promote_field(field: &mut NestedField, target: Type) -> Result<(), ConnectorError> {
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
    Decimal,
}

impl Promotion {
    fn literal(&self, value: &Literal, name: &str) -> Result<Literal, ConnectorError> {
        use PrimitiveLiteral as P;
        match (self, value) {
            (Self::Integer, Literal::Primitive(P::Int(n))) => Ok(Literal::long(*n)),
            (Self::Float, Literal::Primitive(P::Float(n))) => Ok(Literal::double(n.0)),
            (Self::Decimal, Literal::Primitive(P::Int128(_))) => Ok(value.clone()),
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
mod tests;
