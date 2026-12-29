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

//! Project DATE and timestamp bounds before their source declaration and
//! file format are lost. Both statistics consumers use the same read values.
use super::{ConnectorError, StatisticsFileFacts, corrupt};
use crate::iceberg::spec::{Literal, PrimitiveLiteral, PrimitiveType, TableMetadata, Transform};
use crate::manifest::scan_pruning::bounds_describe_read_values;
use crate::schema_mapping::date_promotion::DatePromotion;

pub(super) fn identity_value<'a, F: StatisticsFileFacts>(
    metadata: &TableMetadata,
    file: &'a F,
    field_id: i32,
) -> Result<Option<Option<&'a Literal>>, ConnectorError> {
    let Some(spec_id) = file.partition_spec_id() else {
        return Ok(None);
    };
    let spec = metadata
        .partition_spec_by_id(spec_id)
        .ok_or_else(|| corrupt("statistics file references an absent partition spec"))?;
    let Some(ordinal) = spec
        .fields()
        .iter()
        .position(|field| field.source_id == field_id && field.transform == Transform::Identity)
    else {
        return Ok(None);
    };
    let partition = file
        .partition_values()
        .ok_or_else(|| corrupt("statistics file is missing its declared partition values"))?;
    partition
        .fields()
        .get(ordinal)
        .map(|value| Some(value.as_ref()))
        .ok_or_else(|| corrupt("statistics partition tuple arity differs from its spec"))
}

pub(super) struct TemporalTarget<'a> {
    metadata: &'a TableMetadata,
    ty: &'a PrimitiveType,
}

impl<'a> TemporalTarget<'a> {
    pub(super) fn new(metadata: &'a TableMetadata, ty: &'a PrimitiveType) -> Option<Self> {
        matches!(
            ty,
            PrimitiveType::Date
                | PrimitiveType::Timestamp
                | PrimitiveType::TimestampNs
                | PrimitiveType::Timestamptz
                | PrimitiveType::TimestamptzNs
        )
        .then_some(Self { metadata, ty })
    }

    pub(super) fn file_bound(
        &self,
        file: &impl StatisticsFileFacts,
        id: i32,
        lower: bool,
    ) -> Result<Option<i64>, ConnectorError> {
        self.bound(file, id, lower, identity_value(self.metadata, file, id)?)
    }

    pub(super) fn bound(
        &self,
        file: &impl StatisticsFileFacts,
        id: i32,
        lower: bool,
        identity: Option<Option<&Literal>>,
    ) -> Result<Option<i64>, ConnectorError> {
        let manifest = file.manifest();
        let bounds = if lower {
            &manifest.lower_bounds
        } else {
            &manifest.upper_bounds
        };
        let format = Some(manifest.file_format);
        // ORC timestamp values come from the identity slot when present.
        // Written extrema can be in a different second, even for an all-NULL slot.
        if !bounds_describe_read_values(self.ty, format) && identity.is_some() {
            return self.identity_ticks(identity.flatten());
        }
        let Some(bound) = bounds.get(&id) else {
            return self.identity_ticks(identity.flatten());
        };
        let source = bound.data_type();
        if source == self.ty {
            if !bounds_describe_read_values(source, format) {
                return Ok(None);
            }
            return self.ticks(bound.literal());
        }
        // ORC DATE values are not subject to ORC timestamp normalization.
        if let Some(unit) = DatePromotion::bind(self.metadata.format_version(), source, self.ty)
            && let PrimitiveLiteral::Int(days) = bound.literal()
        {
            return Ok(unit.midnight(*days));
        }
        Err(corrupt(format!(
            "Iceberg statistics field {id} cannot promote {source} to {}",
            self.ty
        )))
    }

    fn identity_ticks(&self, value: Option<&Literal>) -> Result<Option<i64>, ConnectorError> {
        match value {
            None => Ok(None),
            Some(Literal::Primitive(value)) => self.ticks(value),
            Some(_) => Err(corrupt("Iceberg temporal identity must be primitive")),
        }
    }

    fn ticks(&self, value: &PrimitiveLiteral) -> Result<Option<i64>, ConnectorError> {
        match (self.ty, value) {
            (PrimitiveType::Date, PrimitiveLiteral::Int(days)) => Ok(Some(i64::from(*days))),
            (
                PrimitiveType::Timestamp
                | PrimitiveType::TimestampNs
                | PrimitiveType::Timestamptz
                | PrimitiveType::TimestamptzNs,
                PrimitiveLiteral::Long(ticks),
            ) => Ok(Some(*ticks)),
            _ => Err(corrupt(
                "Iceberg temporal bound does not match its declaration",
            )),
        }
    }
}

#[cfg(test)]
#[path = "temporal_bounds/tests/mod.rs"]
mod tests;
