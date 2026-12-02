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

use std::num::NonZeroU64;

use novarocks_spi::connector::read_stack::{Range, TupleDomain};
use novarocks_spi::connector::{ConnectorError, ConnectorOwnedMetadata};

use crate::iceberg::spec::{
    FieldSummary, FormatVersion, ManifestContentType, ManifestFile, PartitionSpec, PrimitiveType,
    Schema, StructType, TableMetadata, Transform, Type,
};
use crate::typed_read::IcebergColumnHandle;

use super::partition_types::legal_partition_type_join;

mod projection;
use projection::{ScanSummaryBounds, may_match_range, variable_payload};

/// Request-local inclusive selection over a complete list's data descriptors.
pub(crate) struct ScanManifestSelector<'a> {
    metadata: &'a TableMetadata,
    schema: &'a Schema,
    predicate: &'a TupleDomain<IcebergColumnHandle>,
    last_source: Option<(i32, Option<FieldTypes>)>,
}

impl<'a> ScanManifestSelector<'a> {
    pub(crate) fn new(
        metadata: &'a TableMetadata,
        schema: &'a Schema,
        predicate: &'a TupleDomain<IcebergColumnHandle>,
    ) -> Self {
        Self {
            metadata,
            schema,
            predicate,
            last_source: None,
        }
    }

    pub(crate) async fn may_match<E>(
        &mut self,
        manifest: &ManifestFile,
        spec: &PartitionSpec,
        partition_type: &StructType,
        mut check: impl FnMut() -> Result<(), E> + Send,
        backing: Option<&mut ConnectorOwnedMetadata>,
        map_error: fn(ConnectorError) -> E,
    ) -> Result<bool, E> {
        if manifest.content != ManifestContentType::Data {
            return Ok(true);
        }
        let Some(summaries) = manifest.partitions.as_deref() else {
            return Ok(true);
        };
        let fields = spec.fields();
        let types = partition_type.fields();
        if fields.is_empty() || summaries.len() != fields.len() || types.len() != fields.len() {
            return Ok(true);
        }
        let Some(domains) = self.predicate.domains() else {
            // The caller has an earlier whole-domain fast path.
            return Ok(true);
        };
        let mut work = ProjectionWork::new(&mut check, backing, map_error);
        let summary = Summary {
            spec,
            partition_type,
            fields: summaries,
        };
        for (column, domain) in domains {
            work.step().await?;
            if !column.is_base_column() || domain.is_all() {
                continue;
            }
            let source = column.base_field_id();
            if !summary.references(source, &mut work).await? {
                continue;
            }
            let Some(types) = self.field_types(source, &mut work).await? else {
                continue;
            };
            if domain.null_allowed() && summary.null_may_match(source, &mut work).await? {
                continue;
            }

            // A range or an IN point is an independent alternative. A single
            // writer interpretation must agree with every transform of this
            // source. Different interpretations are combined by union.
            let mut column_matches = false;
            for range in domain.values().ranges() {
                work.step().await?;
                if summary
                    .range_may_match(source, &types, range, &mut work)
                    .await?
                {
                    column_matches = true;
                    break;
                }
            }
            if !column_matches {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn field_types<E>(
        &mut self,
        source: i32,
        work: &mut ProjectionWork<'_, E>,
    ) -> Result<Option<FieldTypes>, E> {
        if let Some((previous, result)) = &self.last_source
            && *previous == source
        {
            return Ok(result.clone());
        }
        let types = FieldTypes::for_source(self.metadata, self.schema, source, work).await?;
        self.last_source = Some((source, types.clone()));
        Ok(types)
    }
}

struct Summary<'a> {
    spec: &'a PartitionSpec,
    partition_type: &'a StructType,
    fields: &'a [FieldSummary],
}

impl Summary<'_> {
    async fn references<E>(
        &self,
        source: i32,
        work: &mut ProjectionWork<'_, E>,
    ) -> Result<bool, E> {
        for field in self.spec.fields() {
            work.step().await?;
            if field.source_id == source && supports_pruning(field.transform) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn null_may_match<E>(
        &self,
        source: i32,
        work: &mut ProjectionWork<'_, E>,
    ) -> Result<bool, E> {
        for ((field, summary), partition) in self
            .spec
            .fields()
            .iter()
            .zip(self.fields)
            .zip(self.partition_type.fields())
        {
            work.step().await?;
            if field.source_id == source
                && partition.id == field.field_id
                && matches!(partition.field_type.as_ref(), Type::Primitive(_))
                && supports_pruning(field.transform)
                && !summary.contains_null
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn range_may_match<E>(
        &self,
        source: i32,
        types: &FieldTypes,
        range: &Range,
        work: &mut ProjectionWork<'_, E>,
    ) -> Result<bool, E> {
        for writer in types.writers() {
            let mut matches = true;
            for ((field, summary), partition) in self
                .spec
                .fields()
                .iter()
                .zip(self.fields)
                .zip(self.partition_type.fields())
            {
                work.step().await?;
                if field.source_id != source || !supports_pruning(field.transform) {
                    continue;
                }
                let Type::Primitive(partition_type) = partition.field_type.as_ref() else {
                    continue;
                };
                if partition.id != field.field_id {
                    continue;
                }
                let Ok(Type::Primitive(result)) = field
                    .transform
                    .result_type(&Type::Primitive(writer.clone()))
                else {
                    // This writer could not have used this known transform in
                    // the descriptor's spec (for example DATE with hour).
                    matches = false;
                    break;
                };
                if legal_partition_type_join(types.version, partition_type, &result).is_none() {
                    continue;
                }
                if matches!(field.transform, Transform::Bucket(_)) && range.single_value().is_none()
                {
                    continue;
                }
                work.reserve_range(partition_type, summary, field.transform, range)
                    .await?;
                let bounds = ScanSummaryBounds::new(
                    partition_type,
                    summary,
                    types.has_narrow_encoding(partition_type),
                );
                if !may_match_range(field.transform, range, &types.query, &writer, &bounds) {
                    matches = false;
                    break;
                }
            }
            if matches {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn supports_pruning(transform: Transform) -> bool {
    !matches!(
        transform,
        Transform::Unknown | Transform::Void | Transform::Bucket(0) | Transform::Truncate(0)
    ) && !matches!(transform, Transform::Bucket(width) | Transform::Truncate(width) if i32::try_from(width).is_err())
}

#[derive(Clone)]
struct FieldTypes {
    version: FormatVersion,
    query: PrimitiveType,
    historical: PrimitiveType,
    has_int: bool,
    has_float: bool,
}

impl FieldTypes {
    async fn for_source<E>(
        metadata: &TableMetadata,
        schema: &Schema,
        source: i32,
        work: &mut ProjectionWork<'_, E>,
    ) -> Result<Option<Self>, E> {
        let Some(field) = schema.field_by_id(source) else {
            return Ok(None);
        };
        let Type::Primitive(query) = field.field_type.as_ref() else {
            return Ok(None);
        };
        let version = metadata.format_version();
        let mut history = Self {
            version,
            query: query.clone(),
            historical: query.clone(),
            has_int: false,
            has_float: false,
        };
        let mut found = false;
        for schema in metadata.schemas_iter() {
            work.step().await?;
            let Some(field) = schema.field_by_id(source) else {
                continue;
            };
            let Type::Primitive(writer) = field.field_type.as_ref() else {
                return Ok(None);
            };
            let Some(join) = legal_partition_type_join(version, &history.historical, writer) else {
                return Ok(None);
            };
            history.historical = join;
            history.has_int |= *writer == PrimitiveType::Int;
            history.has_float |= *writer == PrimitiveType::Float;
            found = true;
        }
        Ok(found.then_some(history))
    }

    fn writers(&self) -> impl Iterator<Item = PrimitiveType> {
        // A writer schema can be expired while its files remain live. The
        // wider declaration does not prove that all live inputs were written
        // with it. Width still needs retained evidence for decoding a bound.
        let possible_predecessor = match self.historical {
            PrimitiveType::Long => Some(PrimitiveType::Int),
            PrimitiveType::Double => Some(PrimitiveType::Float),
            PrimitiveType::Timestamp | PrimitiveType::TimestampNs
                if self.version == FormatVersion::V3 =>
            {
                Some(PrimitiveType::Date)
            }
            _ => None,
        };
        [Some(self.historical.clone()), possible_predecessor]
            .into_iter()
            .flatten()
    }

    fn has_narrow_encoding(&self, partition: &PrimitiveType) -> bool {
        match partition {
            PrimitiveType::Long => self.has_int,
            PrimitiveType::Double => self.has_float,
            _ => false,
        }
    }
}

struct ProjectionWork<'a, E> {
    check: &'a mut (dyn FnMut() -> Result<(), E> + Send),
    backing: Option<&'a mut ConnectorOwnedMetadata>,
    map_error: fn(ConnectorError) -> E,
    remaining: usize,
    reserved: u64,
}

impl<'a, E> ProjectionWork<'a, E> {
    fn new(
        check: &'a mut (dyn FnMut() -> Result<(), E> + Send),
        backing: Option<&'a mut ConnectorOwnedMetadata>,
        map_error: fn(ConnectorError) -> E,
    ) -> Self {
        Self {
            check,
            backing,
            map_error,
            remaining: Self::WORK_PER_POLL,
            reserved: 0,
        }
    }

    // A scheduler work quantum. The cursor remains inside the same open.
    const WORK_PER_POLL: usize = 64;

    async fn step(&mut self) -> Result<(), E> {
        (self.check)()?;
        if self.remaining == 0 {
            tokio::task::yield_now().await;
            (self.check)()?;
            self.remaining = Self::WORK_PER_POLL;
        }
        self.remaining -= 1;
        Ok(())
    }

    async fn reserve_range(
        &mut self,
        ty: &PrimitiveType,
        summary: &FieldSummary,
        transform: Transform,
        range: &Range,
    ) -> Result<(), E> {
        let bytes = |bound: &Option<crate::iceberg::spec::ByteBuf>| {
            bound
                .as_ref()
                .map_or(0, |bytes: &crate::iceberg::spec::ByteBuf| {
                    bytes.len() as u64
                })
        };
        let summary_bytes = if matches!(
            ty,
            PrimitiveType::String | PrimitiveType::Binary | PrimitiveType::Fixed(_)
        ) {
            bytes(&summary.lower_bound).saturating_add(bytes(&summary.upper_bound))
        } else {
            0
        };
        let value_bytes = [range.low().value(), range.high().value()]
            .into_iter()
            .flatten()
            .map(variable_payload)
            .max()
            .unwrap_or(0);
        // The decoded pair stays live while a literal and its truncated
        // projection coexist. Bucket/Truncate each box one u32 in the SDK.
        let temporary = match transform {
            Transform::Truncate(_) => value_bytes
                .saturating_mul(2)
                .saturating_add(size_of::<u32>() as u64),
            Transform::Bucket(_) => value_bytes.saturating_add(size_of::<u32>() as u64),
            _ => value_bytes,
        };
        let peak = summary_bytes.saturating_add(temporary);
        if peak > self.reserved
            && let Some(backing) = &mut self.backing
        {
            backing
                .reserve(NonZeroU64::new(peak).expect("increased selector peak is nonzero"))
                .await
                .map_err(self.map_error)?;
            (self.check)()?;
            self.reserved = peak;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
