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

use std::collections::BTreeMap;
use std::sync::Arc;

use novarocks_connector_types::{ConnectorError, Domain, Range, TupleDomain};

use crate::iceberg::spec::{
    DataFileFormat, Datum, FieldSummary, FormatVersion, Literal, ManifestContentType, ManifestFile,
    PartitionSpec, PrimitiveLiteral, PrimitiveType, Schema, Struct, StructType, TableMetadata,
    Transform, Type,
};
use crate::read_snapshot::owned_backing::ScanBacking;
use crate::typed_read::IcebergColumnHandle;

use super::domain_projection::connector_value_ref;
use super::partition_pruning::decode_typed_bound;
use super::partition_types::legal_partition_type_join;

mod projection;
pub(crate) use projection::{project_partition, promote, supports_projection};

/// ORC writers can record a negative fractional timestamp in a different
/// second from the value returned by the reader. A manifest summary has no
/// per-file format, so it cannot rule out such files.
pub(crate) fn bounds_describe_read_values(
    ty: &PrimitiveType,
    format: Option<DataFileFormat>,
) -> bool {
    !matches!(format, None | Some(DataFileFormat::Orc))
        || !matches!(
            ty,
            PrimitiveType::Timestamp
                | PrimitiveType::TimestampNs
                | PrimitiveType::Timestamptz
                | PrimitiveType::TimestamptzNs
        )
}

/// Identity partition values supply the actual read value for timestamps.
pub(crate) fn partition_describes_read_values(
    ty: &PrimitiveType,
    transform: Transform,
    format: Option<DataFileFormat>,
) -> bool {
    transform == Transform::Identity || bounds_describe_read_values(ty, format)
}

/// The partition values that can satisfy one predicate of a scan, kept per
/// partition spec for as long as the scan selects manifests and files.
pub(crate) struct PartitionProjections {
    schema: Arc<Schema>,
    version: FormatVersion,
    predicate: Arc<TupleDomain<IcebergColumnHandle>>,
    specs: BTreeMap<i32, SpecProjection>,
    /// Manifest bounds can be decoded only with this evidence per source.
    encodings: BTreeMap<i32, Option<SummaryEncoding>>,
    backing: ScanBacking,
    /// Total bytes of the kept domains. The backing takes totals too.
    retained: u64,
    /// Steps left before the selection yields. Manifests share it because a
    /// single manifest takes only a few steps.
    remaining: usize,
}

impl std::fmt::Debug for PartitionProjections {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartitionProjections")
            .field("predicate", &self.predicate)
            .finish_non_exhaustive()
    }
}

pub(crate) struct SpecProjection {
    spec: PartitionSpec,
    partition_type: StructType,
    fields: Vec<ProjectedField>,
}

/// A partition field that restricts the scan.
struct ProjectedField {
    index: usize,
    source: i32,
    declared: PrimitiveType,
    transform: Transform,
    partition: PrimitiveType,
    domain: Domain,
}

impl PartitionProjections {
    // A scheduler work quantum. The cursor remains inside the same open.
    const STEPS_PER_POLL: usize = 64;

    pub(crate) fn new(
        schema: Arc<Schema>,
        version: FormatVersion,
        predicate: Arc<TupleDomain<IcebergColumnHandle>>,
        backing: ScanBacking,
    ) -> Self {
        Self {
            schema,
            version,
            predicate,
            specs: BTreeMap::new(),
            encodings: BTreeMap::new(),
            backing,
            retained: 0,
            remaining: Self::STEPS_PER_POLL,
        }
    }

    /// The partition type of a spec that a manifest was already tested with.
    pub(crate) fn partition_type(&self, spec_id: i32) -> Option<&StructType> {
        self.specs.get(&spec_id).map(|spec| &spec.partition_type)
    }

    /// Whether a data manifest can hold a matching file. `load` supplies the
    /// spec and its resolved partition type once per spec.
    pub(crate) async fn manifest_may_match<E>(
        &mut self,
        metadata: &TableMetadata,
        manifest: &ManifestFile,
        load: impl FnOnce() -> Result<(PartitionSpec, StructType), E> + Send,
        mut check: impl FnMut() -> Result<(), E> + Send,
        map_error: fn(ConnectorError) -> E,
    ) -> Result<bool, E> {
        if manifest.content != ManifestContentType::Data {
            return Ok(true);
        }
        let spec_id = manifest.partition_spec_id;
        self.step(&mut check).await?;
        if !self.specs.contains_key(&spec_id) {
            let mut projection = SpecProjection::new(load()?);
            for index in 0..projection.spec.fields().len() {
                self.step(&mut check).await?;
                self.project_field(&mut projection, index)
                    .map_err(map_error)?;
            }
            self.specs.insert(spec_id, projection);
        }
        let spec = &self.specs[&spec_id];
        let Some(summaries) = manifest.partitions.as_deref() else {
            return Ok(true);
        };
        if summaries.len() != spec.partition_type.fields().len() {
            return Ok(true);
        }
        for field in &spec.fields {
            if !partition_describes_read_values(&field.declared, field.transform, None) {
                continue;
            }
            let encoding = match self.encodings.get(&field.source) {
                Some(encoding) => encoding,
                None => {
                    let encoding = SummaryEncoding::for_source(metadata, field.source, &mut check)?;
                    self.encodings.entry(field.source).or_insert(encoding)
                }
            };
            // Conflicting declarations leave the summary without a meaning.
            let Some(encoding) = encoding else {
                continue;
            };
            if !encoding
                .may_match(&field.domain, &field.partition, &summaries[field.index])
                .map_err(map_error)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(crate) fn predicate(&self) -> &Arc<TupleDomain<IcebergColumnHandle>> {
        &self.predicate
    }

    /// The projection of a spec that `for_files` or a manifest already loaded.
    pub(crate) fn loaded(&self, spec_id: i32) -> Option<&SpecProjection> {
        self.specs.get(&spec_id)
    }

    /// The projection used to test files, shared with the manifest selection.
    pub(crate) fn for_files(
        &mut self,
        spec_id: i32,
        load: impl FnOnce() -> Result<(PartitionSpec, StructType), ConnectorError>,
    ) -> Result<&SpecProjection, ConnectorError> {
        if !self.specs.contains_key(&spec_id) {
            let mut projection = SpecProjection::new(load()?);
            for index in 0..projection.spec.fields().len() {
                self.project_field(&mut projection, index)?;
            }
            self.specs.insert(spec_id, projection);
        }
        Ok(&self.specs[&spec_id])
    }

    async fn step<E>(&mut self, check: &mut impl FnMut() -> Result<(), E>) -> Result<(), E> {
        check()?;
        if self.remaining == 0 {
            tokio::task::yield_now().await;
            check()?;
            self.remaining = Self::STEPS_PER_POLL;
        }
        self.remaining -= 1;
        Ok(())
    }

    /// Keep one partition field's values once their backing is admitted.
    fn project_field(
        &mut self,
        projection: &mut SpecProjection,
        index: usize,
    ) -> Result<(), ConnectorError> {
        let field = &projection.spec.fields()[index];
        let (Some(partition), Some(declared), Some(domains)) = (
            projection.partition_type.fields().get(index),
            self.schema.field_by_id(field.source_id),
            self.predicate.domains(),
        ) else {
            return Ok(());
        };
        let (Type::Primitive(resolved), Type::Primitive(declared)) =
            (partition.field_type.as_ref(), declared.field_type.as_ref())
        else {
            return Ok(());
        };
        if partition.id != field.field_id {
            return Ok(());
        }
        for (column, domain) in domains {
            if !column.is_base_column()
                || column.base_field_id() != field.source_id
                || domain.is_all()
            {
                continue;
            }
            let domain =
                project_partition(field.transform, declared, self.version, resolved, domain)?;
            let Some(domain) = domain.filter(|domain| !domain.is_all()) else {
                continue;
            };
            let retained = self.retained.saturating_add(retained_bytes(&domain));
            self.backing.reserve(retained)?;
            self.retained = retained;
            projection.fields.push(ProjectedField {
                index,
                source: field.source_id,
                declared: declared.clone(),
                transform: field.transform,
                partition: resolved.clone(),
                domain,
            });
        }
        Ok(())
    }
}

impl SpecProjection {
    fn new((spec, partition_type): (PartitionSpec, StructType)) -> Self {
        Self {
            spec,
            partition_type,
            fields: Vec::new(),
        }
    }

    pub(crate) fn spec(&self) -> &PartitionSpec {
        &self.spec
    }

    /// Whether a file with these resolved partition values can hold a match.
    /// Identity values already took part in the column statistics.
    pub(crate) fn file_may_match(
        &self,
        partition: Option<&Struct>,
        format: DataFileFormat,
    ) -> Result<bool, ConnectorError> {
        let Some(values) = partition.map(Struct::fields) else {
            return Ok(true);
        };
        if values.len() != self.partition_type.fields().len() {
            return Ok(true);
        }
        for field in &self.fields {
            if field.transform == Transform::Identity
                || !partition_describes_read_values(&field.declared, field.transform, Some(format))
            {
                continue;
            }
            let value = match &values[field.index] {
                None => None,
                Some(Literal::Primitive(value)) => {
                    match connector_value_ref(value, &field.partition) {
                        Some(value) => Some(value),
                        None => continue,
                    }
                }
                Some(_) => continue,
            };
            if !field
                .domain
                .overlaps_bounds(value.is_none(), value.is_some(), value, value)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

fn retained_bytes(domain: &Domain) -> u64 {
    let ranges = domain.values().ranges();
    let payload = |range: &Range| {
        let bounds = match range.single_value() {
            // Both ends of a point share one payload.
            Some(value) => [Some(value), None],
            None => [range.low().value(), range.high().value()],
        };
        bounds
            .into_iter()
            .flatten()
            .filter(|value| {
                use novarocks_connector_types::ConnectorValue::{Fixed, Varbinary, Varchar};
                matches!(value, Varchar(_) | Varbinary(_) | Fixed(_))
            })
            .map(|value| value.payload_bytes() as u64)
            .sum::<u64>()
    };
    std::mem::size_of_val(ranges) as u64 + ranges.iter().map(payload).sum::<u64>()
}

/// Retained schema evidence for reading the summary bounds of one source.
pub(crate) struct SummaryEncoding {
    has_int: bool,
    has_float: bool,
}

impl SummaryEncoding {
    /// `None` when the retained declarations of the field do not agree.
    pub(crate) fn for_source<E>(
        metadata: &TableMetadata,
        source: i32,
        mut check: impl FnMut() -> Result<(), E>,
    ) -> Result<Option<Self>, E> {
        let mut joined: Option<PrimitiveType> = None;
        let mut encoding = Self {
            has_int: false,
            has_float: false,
        };
        for schema in metadata.schemas_iter() {
            check()?;
            let Some(field) = schema.field_by_id(source) else {
                continue;
            };
            let Type::Primitive(writer) = field.field_type.as_ref() else {
                return Ok(None);
            };
            joined = match joined {
                None => Some(writer.clone()),
                Some(previous) => {
                    let join =
                        legal_partition_type_join(metadata.format_version(), &previous, writer);
                    if join.is_none() {
                        return Ok(None);
                    }
                    join
                }
            };
            encoding.has_int |= *writer == PrimitiveType::Int;
            encoding.has_float |= *writer == PrimitiveType::Float;
        }
        Ok(joined.map(|_| encoding))
    }

    /// Whether the summarized partition values can include one of `domain`.
    pub(crate) fn may_match(
        &self,
        domain: &Domain,
        partition: &PrimitiveType,
        summary: &FieldSummary,
    ) -> Result<bool, ConnectorError> {
        let floating = matches!(partition, PrimitiveType::Float | PrimitiveType::Double);
        // SQL can place NaN above regular numbers, while Iceberg bounds
        // describe only the ordinary values.
        let decoded = if floating && summary.contains_nan != Some(false) {
            None
        } else {
            let decode = |bound: &Option<crate::iceberg::spec::ByteBuf>| {
                self.decode(partition, bound.as_ref()?)
            };
            decode(&summary.lower_bound).zip(decode(&summary.upper_bound))
        };
        let bounds = decoded.as_ref().and_then(|(lower, upper)| {
            let lower = connector_value_ref(lower.literal(), partition)?;
            let upper = connector_value_ref(upper.literal(), partition)?;
            (!lower.try_compare_same_type(&upper)?.is_gt()).then_some((lower, upper))
        });
        let (lower, upper) = bounds.unzip();
        domain.overlaps_bounds(summary.contains_null, true, lower, upper)
    }

    fn decode(&self, ty: &PrimitiveType, bytes: &[u8]) -> Option<Datum> {
        match ty {
            PrimitiveType::Long if bytes.len() == 4 && !self.has_int => return None,
            PrimitiveType::Double if bytes.len() == 4 && !self.has_float => return None,
            PrimitiveType::Decimal { .. }
                if bytes.is_empty() || bytes.len() > size_of::<i128>() =>
            {
                return None;
            }
            // There is no portable total order of UUID bounds across writers.
            PrimitiveType::Uuid => return None,
            _ => {}
        }
        let datum = decode_typed_bound(ty, bytes)?;
        if datum.is_nan() {
            return None;
        }
        if let (PrimitiveType::Decimal { precision, .. }, PrimitiveLiteral::Int128(unscaled)) =
            (ty, datum.literal())
        {
            let limit = 10i128.checked_pow(*precision)?;
            if unscaled.unsigned_abs() >= limit as u128 {
                return None;
            }
        }
        Some(datum)
    }
}

#[cfg(test)]
mod tests;
