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

//! Modify one declared field. DATE promotion also changes the representation
//! of each default containing that field, including defaults on its ancestors.
use arrow::temporal_conversions::timestamp_us_to_datetime;
use novarocks_connector_types::ConnectorError;
use std::sync::Arc;

use super::{composite_children, field_index, invalid, rebuild_composite, unsupported};
use crate::iceberg::{
    TableRequirement,
    spec::{FormatVersion, Literal, NestedField, PrimitiveLiteral, TableMetadata, Transform, Type},
};
use crate::schema_mapping::date_promotion::DatePromotion;

#[derive(Debug)]
pub(super) struct PromotedDate {
    id: i32,
    unit: DatePromotion,
}

impl PromotedDate {
    pub(super) fn check_partitioning(
        &self,
        metadata: &TableMetadata,
        requirements: &mut Vec<TableRequirement>,
    ) -> Result<(), ConnectorError> {
        for spec in metadata.partition_specs_iter() {
            for field in spec.fields().iter().filter(|f| f.source_id == self.id) {
                match field.transform {
                    Transform::Void => {}
                    // Calendar values survive the conversion. The Java REST
                    // catalog retains the DATE transform object, though, and
                    // rejects it when validating the current spec on commit.
                    Transform::Day | Transform::Month | Transform::Year => {
                        if spec.spec_id() == metadata.default_partition_spec_id() {
                            return Err(unsupported(format!(
                                "Iceberg DATE promotion cannot rebind active {} partitioning of field {} in spec {}",
                                field.transform,
                                self.id,
                                spec.spec_id()
                            )));
                        }
                    }
                    _ => {
                        return Err(unsupported(format!(
                            "Iceberg DATE promotion cannot preserve {} partitioning of field {} in spec {}",
                            field.transform,
                            self.id,
                            spec.spec_id()
                        )));
                    }
                }
            }
        }
        // A concurrent writer can introduce a new spec or switch to an
        // existing one even when this table is currently unpartitioned.
        requirements.extend([
            TableRequirement::DefaultSpecIdMatch {
                default_spec_id: metadata.default_partition_spec_id(),
            },
            TableRequirement::LastAssignedPartitionIdMatch {
                last_assigned_partition_id: metadata.last_partition_id(),
            },
        ]);
        Ok(())
    }
}

pub(super) fn modify_column(
    fields: &mut [Arc<NestedField>],
    path: &[Arc<str>],
    version: FormatVersion,
    target: impl FnOnce() -> Result<Type, ConnectorError>,
) -> Result<Option<PromotedDate>, ConnectorError> {
    modify(fields, path, 0, version, target, &mut Vec::new())
}

fn modify(
    fields: &mut [Arc<NestedField>],
    path: &[Arc<str>],
    depth: usize,
    version: FormatVersion,
    target: impl FnOnce() -> Result<Type, ConnectorError>,
    slots: &mut Vec<usize>,
) -> Result<Option<PromotedDate>, ConnectorError> {
    let name = path
        .get(depth)
        .ok_or_else(|| invalid("Iceberg column path is empty"))?;
    let index = field_index(fields, name)?;
    let field = Arc::make_mut(&mut fields[index]);
    let (next, promotion) = if depth + 1 == path.len() {
        let target = target()?;
        let unit = match (field.field_type.as_ref(), &target) {
            (Type::Primitive(source), Type::Primitive(destination)) => {
                DatePromotion::bind(version, source, destination)
            }
            _ => None,
        };
        match unit {
            Some(unit) => (target, Some(PromotedDate { id: field.id, unit })),
            None => {
                crate::schema_mapping::promotion::promote_field(field, target)?;
                return Ok(None);
            }
        }
    } else {
        let mut children = composite_children(&field.field_type)?;
        let promotion = modify(&mut children, path, depth + 1, version, target, slots)?;
        (rebuild_composite(&field.field_type, children)?, promotion)
    };
    if let Some(date) = &promotion {
        for (name, default) in [
            ("initial-default", &mut field.initial_default),
            ("write-default", &mut field.write_default),
        ] {
            if let Some(value) = default.take() {
                *default = Some(convert(value, slots, date.unit).map_err(|reason| {
                    let path = path.join(".");
                    unsupported(format!(
                        "Iceberg field {path} (ID {}) {name}: {reason}",
                        date.id
                    ))
                })?);
            }
        }
        // Record the old child ordinal as we unwind. MODIFY neither inserts
        // nor reorders fields. Ancestors may hold many values for this path.
        slots.push(index);
    }
    *field.field_type = next;
    Ok(promotion)
}

fn convert(value: Literal, slots: &[usize], unit: DatePromotion) -> Result<Literal, &'static str> {
    let Some((&slot, children)) = slots.split_last() else {
        let Literal::Primitive(PrimitiveLiteral::Int(days)) = value else {
            return Err("expected DATE day offset");
        };
        let ticks = unit
            .midnight(days)
            .ok_or("DATE overflows the target timestamp at midnight")?;
        // The SDK serializes timestamp defaults using chrono's calendar,
        // which has a narrower range than the microsecond storage type.
        if unit == DatePromotion::Micros && timestamp_us_to_datetime(ticks).is_none() {
            return Err("DATE is outside the timestamp default codec range");
        }
        return Ok(Literal::timestamp(ticks));
    };
    let child = |v| convert(v, children, unit);
    match value {
        Literal::Struct(record) => {
            let mut fields: Vec<_> = record.into_iter().collect();
            let selected = fields
                .get_mut(slot)
                .ok_or("missing field in STRUCT default")?;
            *selected = selected.take().map(child).transpose()?;
            Ok(Literal::Struct(fields.into_iter().collect()))
        }
        Literal::List(items) if slot == 0 => Ok(Literal::List(
            items
                .into_iter()
                .map(|item| item.map(child).transpose())
                .collect::<Result<_, _>>()?,
        )),
        Literal::Map(entries) => Ok(Literal::Map(
            entries
                .into_iter()
                .map(|(key, value)| match slot {
                    0 => Ok((child(key)?, value)),
                    1 => Ok((key, value.map(child).transpose()?)),
                    _ => Err("unexpected MAP child in default"),
                })
                .collect::<Result<_, _>>()?,
        )),
        _ => Err("default does not match the declared field path"),
    }
}

#[cfg(test)]
#[path = "date_promotion/tests/mod.rs"]
mod tests;
