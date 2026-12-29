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

use novarocks_connector_types::{
    Bound, ConnectorError, ConnectorValueRef, Domain, Range, ValueSet,
};

use crate::iceberg::expr::{
    BinaryExpression, BoundPredicate, BoundReference, PredicateOperator, SetExpression,
    UnaryExpression,
};
use crate::iceberg::spec::{
    DataContentType, Datum, FormatVersion, Literal, ManifestFile, PartitionField, PrimitiveType,
    TableMetadata, Transform, Type,
};
use crate::iceberg::{Error, ErrorKind, Result};
use crate::manifest::domain_projection::{
    connector_native_datum, connector_value_ref, connector_value_type, range_comparisons,
};
use crate::manifest::partition_types::{legal_partition_type_join, resolved_partition_primitive};
use crate::manifest::scan_pruning::{
    SummaryEncoding, partition_describes_read_values, project_partition, promote,
};
use crate::scalar_integer_domain::metadata_declarations;

use super::super::conflict::CandidateFile;
use super::super::delete_condition::{DeleteCondition, IcebergDeleteConditionFact};
use super::super::model::CommitOperation;
use super::super::new_manifests::commit_validation_error_for;
use super::FileVerdict;
use super::metrics::MetricEvidence;

pub(super) struct ConditionJudge {
    never: bool,
    fields: Vec<FieldJudge>,
    /// Partition field count of every prepared spec.
    specs: BTreeMap<i32, usize>,
}

struct FieldJudge {
    id: i32,
    primitive: PrimitiveType,
    /// The complete column condition in the current type.
    domain: Domain,
    /// The same condition as alternatives of conjoined comparisons.
    arms: Vec<Vec<Comparison>>,
    encoding: Option<SummaryEncoding>,
    specs: BTreeMap<i32, Vec<ColumnProjection>>,
}

/// The whole column condition on one partition field. It can only exclude.
struct ColumnProjection {
    transform: Transform,
    index: usize,
    partition: PrimitiveType,
    domain: Option<Domain>,
}

struct Comparison {
    predicate: BoundPredicate,
    matching: Domain,
    /// Every value that fails the comparison, unless that has no small form.
    opposite: Option<Domain>,
    /// In the order of the column projections of the same spec.
    specs: BTreeMap<i32, Vec<ComparisonProjection>>,
}

struct ComparisonProjection {
    matching: Option<Domain>,
    opposite: Opposite,
}

enum Opposite {
    /// The transform keeps the value, so `matching` is the comparison itself.
    Exact,
    Projected(Option<Domain>),
}

enum PartitionValue<'a> {
    Null,
    Known(ConnectorValueRef<'a>),
    /// Outside the order of the column type, such as NaN.
    Unordered,
}

impl PartitionValue<'_> {
    fn may_be_in(&self, domain: &Option<Domain>) -> Result<bool> {
        let Some(domain) = domain else {
            return Ok(true);
        };
        let (null, value) = match self {
            Self::Null => (true, None),
            Self::Known(value) => (false, Some(*value)),
            Self::Unordered => (false, None),
        };
        domain
            .overlaps_bounds(null, !null, value, value)
            .map_err(domain_error)
    }
}

impl ColumnProjection {
    fn value<'a>(&self, values: &'a [Option<Literal>]) -> Result<PartitionValue<'a>> {
        let invalid = || {
            Error::new(
                ErrorKind::DataInvalid,
                format!("Invalid delete partition value at index {}", self.index),
            )
        };
        let Some(value) = values.get(self.index).ok_or_else(invalid)? else {
            return Ok(PartitionValue::Null);
        };
        let Literal::Primitive(stored) = value else {
            return Err(invalid());
        };
        if !self
            .partition
            .compatible(&resolved_partition_primitive(stored, &self.partition))
        {
            return Err(invalid());
        }
        Ok(connector_value_ref(stored, &self.partition)
            .map_or(PartitionValue::Unordered, PartitionValue::Known))
    }
}

impl ConditionJudge {
    pub(super) fn for_base(
        fact: &IcebergDeleteConditionFact,
        metadata: &TableMetadata,
        operation: CommitOperation,
    ) -> Result<Self> {
        if fact.table_uuid != metadata.uuid() {
            return Err(commit_validation_error_for(
                operation,
                "Filtered delete target table identity changed",
            ));
        }
        Self::bind(&fact.condition, metadata, operation)
    }

    pub(super) fn bind(
        condition: &DeleteCondition,
        metadata: &TableMetadata,
        operation: CommitOperation,
    ) -> Result<Self> {
        let mut fields = Vec::new();
        if let DeleteCondition::Fields(conditions) = condition {
            let schema = metadata.current_schema();
            let declarations = metadata_declarations(metadata).map_err(|error| {
                Error::new(ErrorKind::DataInvalid, error.message()).with_source(error)
            })?;
            for field in conditions {
                let id = field.field_id;
                let conflict = || {
                    commit_validation_error_for(
                        operation,
                        format!(
                            "Cannot preserve filtered delete field {id} in the current table schema"
                        ),
                    )
                };
                let target = schema.as_struct().field_by_id(id).ok_or_else(conflict)?;
                let primitive = target.field_type.as_primitive_type().ok_or_else(conflict)?;
                if !is_order_preserving_promotion(
                    metadata.format_version(),
                    &field.primitive,
                    primitive,
                ) || declarations.get(&id).copied() != field.integer_domain
                {
                    return Err(conflict());
                }
                let accessor = schema.accessor_by_field_id(id).ok_or_else(conflict)?;
                let term = BoundReference::new(target.name.clone(), target.clone(), accessor);
                let domain = promote_domain(&field.domain, &field.primitive, primitive)
                    .map_err(domain_error)?
                    .ok_or_else(conflict)?;
                let arms = comparisons(&term, primitive, &domain)
                    .map_err(domain_error)?
                    .ok_or_else(conflict)?;
                fields.push(FieldJudge {
                    id,
                    primitive: primitive.clone(),
                    domain,
                    arms,
                    encoding: None,
                    specs: BTreeMap::new(),
                });
            }
        }
        Ok(Self {
            never: matches!(condition, DeleteCondition::Never),
            fields,
            specs: BTreeMap::new(),
        })
    }

    pub(super) fn prepare_specs(
        &mut self,
        metadata: &TableMetadata,
        spec_ids: impl IntoIterator<Item = i32>,
        active: &impl Fn() -> Result<()>,
    ) -> Result<()> {
        if self.fields.is_empty() {
            return Ok(());
        }
        for spec_id in spec_ids {
            active()?;
            let std::collections::btree_map::Entry::Vacant(slot) = self.specs.entry(spec_id) else {
                continue;
            };
            let spec = metadata.partition_spec_by_id(spec_id).ok_or_else(|| {
                Error::new(
                    ErrorKind::DataInvalid,
                    format!("Unknown delete manifest partition spec {spec_id}"),
                )
            })?;
            slot.insert(spec.fields().len());
            for field in &mut self.fields {
                field.prepare_spec(metadata, spec_id, spec.fields(), active)?;
            }
        }
        Ok(())
    }

    pub(super) fn manifest_may_match(&self, manifest: &ManifestFile) -> Result<bool> {
        if self.never {
            return Ok(false);
        }
        let Some(summaries) = manifest.partitions.as_deref() else {
            return Ok(true);
        };
        let spec = manifest.partition_spec_id;
        if self.specs.get(&spec) != Some(&summaries.len()) {
            return Ok(true);
        }
        for field in &self.fields {
            let (Some(encoding), Some(projections)) = (&field.encoding, field.specs.get(&spec))
            else {
                continue;
            };
            for projection in projections {
                if !partition_describes_read_values(&field.primitive, projection.transform, None) {
                    continue;
                }
                if let Some(domain) = &projection.domain
                    && !encoding
                        .may_match(domain, &projection.partition, &summaries[projection.index])
                        .map_err(domain_error)?
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    pub(super) fn file_verdict(&self, candidate: &CandidateFile<'_>) -> Result<FileVerdict> {
        let file = candidate.file;
        if file.record_count() == 0 {
            return Ok(FileVerdict::All);
        }
        if self.never {
            return Ok(FileVerdict::None);
        }
        if self.fields.is_empty() {
            return Ok(FileVerdict::All);
        }
        if self.specs.get(&candidate.spec_id) != Some(&file.partition().fields().len()) {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Invalid partition tuple for spec {}: {}",
                    candidate.spec_id,
                    file.file_path()
                ),
            ));
        }
        let equality_ids = if file.content_type() == DataContentType::EqualityDeletes {
            file.equality_ids()
        } else {
            None
        };
        let mut result = FileVerdict::All;
        for field in &self.fields {
            let metrics_apply = file.content_type() == DataContentType::Data
                || equality_ids
                    .as_deref()
                    .is_some_and(|ids| ids.contains(&field.id));
            result = result.and(field.file_verdict(candidate, metrics_apply)?);
            if result == FileVerdict::None {
                break;
            }
        }
        Ok(result)
    }
}

impl FieldJudge {
    fn prepare_spec(
        &mut self,
        metadata: &TableMetadata,
        spec_id: i32,
        partitions: &[PartitionField],
        active: &impl Fn() -> Result<()>,
    ) -> Result<()> {
        let partitions: Vec<_> = partitions
            .iter()
            .enumerate()
            .filter(|(_, partition)| partition.source_id == self.id)
            .collect();
        if partitions.is_empty() {
            return Ok(());
        }
        // A historical transform such as bucket can change when its source
        // type changes. Only project when the retained source declarations
        // preserve the ordering and transform meaning.
        for schema in metadata.schemas_iter() {
            active()?;
            if let Some(source) = schema.field_by_id(self.id)
                && !source
                    .field_type
                    .as_primitive_type()
                    .is_some_and(|previous| {
                        is_order_preserving_promotion(
                            metadata.format_version(),
                            previous,
                            &self.primitive,
                        )
                    })
            {
                return Ok(());
            }
        }
        if self.encoding.is_none() {
            self.encoding = SummaryEncoding::for_source(metadata, self.id, active)?;
        }
        let mut columns = Vec::new();
        for (index, field) in partitions {
            active()?;
            let transform = field.transform;
            let Some(partition) = partition_primitive(transform, &self.primitive)? else {
                continue;
            };
            let project = |source: &Domain| {
                project_partition(
                    transform,
                    &self.primitive,
                    metadata.format_version(),
                    &partition,
                    source,
                )
                .map_err(domain_error)
            };
            let exact = keeps_value(transform, &self.primitive);
            for comparison in self.arms.iter_mut().flatten() {
                active()?;
                let matching = project(&comparison.matching)?;
                let opposite = if exact
                    && matching
                        .as_ref()
                        .is_some_and(|matching| !matching.values().is_all())
                {
                    Opposite::Exact
                } else {
                    Opposite::Projected(match &comparison.opposite {
                        Some(opposite) => project(opposite)?,
                        None => None,
                    })
                };
                comparison
                    .specs
                    .entry(spec_id)
                    .or_default()
                    .push(ComparisonProjection { matching, opposite });
            }
            let domain = project(&self.domain)?;
            columns.push(ColumnProjection {
                transform,
                index,
                partition,
                domain,
            });
        }
        self.specs.insert(spec_id, columns);
        Ok(())
    }

    fn file_verdict(
        &self,
        candidate: &CandidateFile<'_>,
        metrics_apply: bool,
    ) -> Result<FileVerdict> {
        let file = candidate.file;
        let mut values = Vec::new();
        for projection in self.specs.get(&candidate.spec_id).into_iter().flatten() {
            // Keep the ordinal aligned with both arms of the comparison.
            if !partition_describes_read_values(
                &self.primitive,
                projection.transform,
                Some(file.file_format()),
            ) {
                values.push(None);
                continue;
            }
            let value = projection.value(file.partition().fields())?;
            if !value.may_be_in(&projection.domain)? {
                return Ok(FileVerdict::None);
            }
            values.push(Some(value));
        }
        let mut metrics = None;
        let mut result = FileVerdict::None;
        for arm in &self.arms {
            let mut arm_verdict = FileVerdict::All;
            for comparison in arm {
                let partition = comparison.partition_verdict(candidate.spec_id, &values)?;
                let verdict = if partition == FileVerdict::Partial && metrics_apply {
                    metrics
                        .get_or_insert_with(|| {
                            MetricEvidence::new(
                                file,
                                self.id,
                                &self.primitive,
                                candidate.metadata.format_version(),
                            )
                        })
                        .verdict(&comparison.predicate)
                } else {
                    partition
                };
                arm_verdict = arm_verdict.and(verdict);
                if arm_verdict == FileVerdict::None {
                    break;
                }
            }
            result = result.or(arm_verdict);
            if result == FileVerdict::All {
                break;
            }
        }
        Ok(result)
    }
}

impl Comparison {
    fn partition_verdict(
        &self,
        spec_id: i32,
        values: &[Option<PartitionValue<'_>>],
    ) -> Result<FileVerdict> {
        let mut verdict = FileVerdict::Partial;
        let projections = self.specs.get(&spec_id).into_iter().flatten();
        for (projection, value) in projections.zip(values) {
            let Some(value) = value else {
                continue;
            };
            if !value.may_be_in(&projection.matching)? {
                return Ok(FileVerdict::None);
            }
            let all = match &projection.opposite {
                Opposite::Exact => !matches!(value, PartitionValue::Unordered),
                Opposite::Projected(opposite) => !value.may_be_in(opposite)?,
            };
            if all {
                verdict = FileVerdict::All;
            }
        }
        Ok(verdict)
    }
}

/// `None` for a transform whose values say nothing about the source.
fn partition_primitive(
    transform: Transform,
    source: &PrimitiveType,
) -> Result<Option<PrimitiveType>> {
    match transform {
        Transform::Void | Transform::Unknown => return Ok(None),
        Transform::Bucket(width) | Transform::Truncate(width)
            if width == 0
                || matches!(transform, Transform::Bucket(_)) && i32::try_from(width).is_err() =>
        {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Invalid delete partition transform {transform}"),
            ));
        }
        _ => {}
    }
    match transform.result_type(&Type::Primitive(source.clone()))? {
        Type::Primitive(primitive) => Ok(Some(primitive)),
        _ => Err(Error::new(
            ErrorKind::DataInvalid,
            "Non-primitive delete partition result",
        )),
    }
}

/// Whether every writer of this source type stored the source value itself.
fn keeps_value(transform: Transform, source: &PrimitiveType) -> bool {
    match transform {
        Transform::Identity => true,
        Transform::Day => *source == PrimitiveType::Date,
        Transform::Truncate(1) => matches!(
            source,
            PrimitiveType::Int | PrimitiveType::Long | PrimitiveType::Decimal { .. }
        ),
        _ => false,
    }
}

fn promote_domain(
    domain: &Domain,
    source: &PrimitiveType,
    target: &PrimitiveType,
) -> std::result::Result<Option<Domain>, ConnectorError> {
    let Some(value_type) = connector_value_type(target) else {
        return Ok(None);
    };
    let promote_bound = |bound: &Bound| {
        Some(match bound {
            Bound::Unbounded => Bound::Unbounded,
            Bound::Inclusive(value) => Bound::Inclusive(promote(value, source, target)?),
            Bound::Exclusive(value) => Bound::Exclusive(promote(value, source, target)?),
        })
    };
    let mut ranges = Vec::with_capacity(domain.values().ranges().len());
    for range in domain.values().ranges() {
        let (Some(low), Some(high)) = (promote_bound(range.low()), promote_bound(range.high()))
        else {
            return Ok(None);
        };
        ranges.push(Range::try_new(value_type, low, high)?);
    }
    Ok(Some(Domain::new(
        ValueSet::of_ranges(value_type, ranges)?,
        domain.null_allowed(),
    )))
}

/// Split a column condition into alternatives of conjoined comparisons, which
/// is the form that column metrics can settle one by one.
fn comparisons(
    term: &BoundReference,
    primitive: &PrimitiveType,
    domain: &Domain,
) -> std::result::Result<Option<Vec<Vec<Comparison>>>, ConnectorError> {
    let value_type = domain.value_type();
    let values = domain.values();
    if domain.is_all() {
        return Ok(Some(vec![Vec::new()]));
    }
    let unary = |op, matching, opposite| {
        vec![Comparison {
            predicate: BoundPredicate::Unary(UnaryExpression::new(op, term.clone())),
            matching,
            opposite: Some(opposite),
            specs: BTreeMap::new(),
        }]
    };
    let datum = |value| {
        connector_native_datum(value, primitive).filter(|datum| datum.data_type() == primitive)
    };
    let mut arms = Vec::new();
    if domain.null_allowed() {
        arms.push(unary(
            PredicateOperator::IsNull,
            Domain::only_null(value_type),
            Domain::not_null(value_type),
        ));
    }
    if values.is_all() {
        arms.push(unary(
            PredicateOperator::NotNull,
            Domain::not_null(value_type),
            Domain::only_null(value_type),
        ));
        return Ok(Some(arms));
    }
    // One side of a value, and everything else including NULL.
    let side = |low: Bound, high: Bound| Range::try_new(value_type, low, high);
    let set = |ranges, null| {
        ValueSet::of_ranges(value_type, ranges).map(|values| Domain::new(values, null))
    };
    if let Some(points) = values.discrete_values() {
        let Some(mut literals) = points
            .iter()
            .map(|value| datum(value))
            .collect::<Option<Vec<Datum>>>()
        else {
            return Ok(None);
        };
        let (predicate, opposite) = match (points.as_slice(), literals.len()) {
            (_, 0) => return Ok(Some(arms)),
            (&[point], _) => (
                BoundPredicate::Binary(BinaryExpression::new(
                    PredicateOperator::Eq,
                    term.clone(),
                    literals.remove(0),
                )),
                Some(set(
                    vec![
                        side(Bound::Unbounded, Bound::Exclusive(point.clone()))?,
                        side(Bound::Exclusive(point.clone()), Bound::Unbounded)?,
                    ],
                    true,
                )?),
            ),
            _ => (
                BoundPredicate::Set(SetExpression::new(
                    PredicateOperator::In,
                    term.clone(),
                    literals.into_iter().collect(),
                )),
                None,
            ),
        };
        arms.push(vec![Comparison {
            predicate,
            matching: Domain::new(values.clone(), false),
            opposite,
            specs: BTreeMap::new(),
        }]);
        return Ok(Some(arms));
    }
    for range in values.ranges() {
        let mut arm = Vec::new();
        for (op, value) in range_comparisons(range) {
            let Some(literal) = datum(value) else {
                return Ok(None);
            };
            let inclusive = Bound::Inclusive(value.clone());
            let exclusive = Bound::Exclusive(value.clone());
            let (matching, opposite) = match op {
                PredicateOperator::GreaterThanOrEq => (
                    side(inclusive, Bound::Unbounded)?,
                    side(Bound::Unbounded, exclusive)?,
                ),
                PredicateOperator::GreaterThan => (
                    side(exclusive, Bound::Unbounded)?,
                    side(Bound::Unbounded, inclusive)?,
                ),
                PredicateOperator::LessThanOrEq => (
                    side(Bound::Unbounded, inclusive)?,
                    side(exclusive, Bound::Unbounded)?,
                ),
                _ => (
                    side(Bound::Unbounded, exclusive)?,
                    side(inclusive, Bound::Unbounded)?,
                ),
            };
            arm.push(Comparison {
                predicate: BoundPredicate::Binary(BinaryExpression::new(op, term.clone(), literal)),
                matching: set(vec![matching], false)?,
                opposite: Some(set(vec![opposite], true)?),
                specs: BTreeMap::new(),
            });
        }
        arms.push(arm);
    }
    Ok(Some(arms))
}

fn domain_error(error: ConnectorError) -> Error {
    Error::new(ErrorKind::Unexpected, error.message()).with_source(error)
}

impl FileVerdict {
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::None, _) | (_, Self::None) => Self::None,
            (Self::All, Self::All) => Self::All,
            _ => Self::Partial,
        }
    }

    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::All, _) | (_, Self::All) => Self::All,
            (Self::None, Self::None) => Self::None,
            _ => Self::Partial,
        }
    }
}

/// These promotions preserve the ordering and literal meaning of every
/// predicate issued in E. Changing the date/timestamp domain can introduce
/// new values within a day and change the transform, so needs a different proof.
pub(super) fn is_order_preserving_promotion(
    version: FormatVersion,
    source: &PrimitiveType,
    target: &PrimitiveType,
) -> bool {
    source == target
        || (!matches!(source, PrimitiveType::Date)
            && legal_partition_type_join(version, source, target).as_ref() == Some(target))
}

pub(super) fn describe(condition: &DeleteCondition) -> String {
    let fields = match condition {
        DeleteCondition::AllRows => return "true".to_owned(),
        DeleteCondition::Never => return "false".to_owned(),
        DeleteCondition::Fields(fields) => fields,
    };
    let ids = fields
        .iter()
        .map(|field| field.field_id.to_string())
        .collect::<Vec<_>>();
    format!("fields [{}]", ids.join(", "))
}
