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

//! Recursive adaptation from physical Iceberg field IDs to the table schema.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanBufferBuilder, FixedSizeListArray, GenericListArray, MapArray,
    OffsetSizeTrait, StructArray, make_array, new_null_array,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use novarocks_connector_types::ConnectorError;
use novarocks_scalar_types::{NR_LOGICAL_TYPE_KEY, ValueLogicalType};

use crate::default_value::materialize_initial_default;
use crate::iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema};
use crate::schema_mapping::{date_promotion::DatePromotion, field_id_for_arrow_field};

use super::super::column_handle::corrupt;
use super::orc_scalar::OrcScalar;
use super::{BindingInput, FieldSources, Literal, partition_constant};
use super::{
    IcebergPhysicalAdaptation, apply_adaptation, initial_default_field, physical_adaptation,
};

#[derive(Debug)]
pub(super) enum AdaptationError {
    Invalid(ConnectorError),
    TypeMismatch {
        field: String,
        source: DataType,
        target: DataType,
        read_error: ConnectorError,
    },
}

impl AdaptationError {
    pub(super) fn into_read_error(self) -> ConnectorError {
        match self {
            Self::Invalid(error)
            | Self::TypeMismatch {
                read_error: error, ..
            } => error,
        }
    }
}

impl From<ConnectorError> for AdaptationError {
    fn from(error: ConnectorError) -> Self {
        Self::Invalid(error)
    }
}

#[derive(Clone, Debug)]
pub(super) struct FieldAdaptation {
    target: FieldRef,
    kind: Adaptation,
    needs_reachability: bool,
    can_reuse: bool,
}

#[derive(Clone, Debug)]
enum Adaptation {
    Leaf(IcebergPhysicalAdaptation),
    Date(DatePromotion),
    Orc(OrcScalar),
    Struct(Vec<StructMember>),
    List(Box<FieldAdaptation>),
    Map(Box<FieldAdaptation>),
    Identity(Option<Literal>),
    DefaultStruct(Vec<StructMember>),
    InitialDefault(Arc<NestedField>),
    TypedNull,
    RequiredMissing,
}

#[derive(Clone, Debug)]
struct StructMember {
    source_slot: Option<usize>,
    adaptation: FieldAdaptation,
}

#[derive(Clone, Copy)]
enum BindingLayout {
    Canonical,
    ScanRoot,
    ScanChild,
}

impl BindingLayout {
    fn child(self) -> Self {
        match self {
            Self::Canonical => Self::Canonical,
            Self::ScanRoot | Self::ScanChild => Self::ScanChild,
        }
    }

    fn retain_leaf(self, source: &Field, target: &Field) -> bool {
        if matches!(self, Self::Canonical)
            || target
                .metadata()
                .get(NR_LOGICAL_TYPE_KEY)
                .and_then(|value| ValueLogicalType::from_metadata_value(value).ok())
                == Some(ValueLogicalType::Variant)
        {
            return false;
        }
        match (source.data_type(), target.data_type()) {
            (DataType::Utf8View, DataType::Utf8 | DataType::LargeUtf8)
            | (DataType::BinaryView, DataType::Binary | DataType::LargeBinary) => true,
            (DataType::Dictionary(keys, values), DataType::Utf8 | DataType::LargeUtf8) => {
                matches!(self, Self::ScanRoot)
                    && **keys == DataType::Int32
                    && matches!(values.as_ref(), DataType::Utf8 | DataType::Utf8View)
            }
            _ => false,
        }
    }
}

fn visit_field_leaf_ids(field: &Field, visit: &mut impl FnMut(i32)) -> Result<(), ConnectorError> {
    match field.data_type() {
        DataType::Struct(children) => {
            for child in children {
                visit_field_leaf_ids(child, visit)?;
            }
        }
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::FixedSizeList(child, _)
        | DataType::Map(child, _) => visit_field_leaf_ids(child, visit)?,
        _ => {
            if let Some(id) = field_id_for_arrow_field(field).map_err(corrupt)? {
                visit(id);
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) struct BindingContext<'a> {
    pub(super) table_schema: &'a Schema,
    pub(super) version: Option<FormatVersion>,
    pub(super) sources: Option<&'a FieldSources<'a>>,
    pub(super) input: BindingInput,
}

impl FieldAdaptation {
    pub(super) fn bind(
        source: Option<&Field>,
        target: &FieldRef,
        table_schema: &Schema,
        version: Option<FormatVersion>,
    ) -> Result<Self, AdaptationError> {
        Self::bind_root(
            source,
            target,
            BindingContext {
                table_schema,
                version,
                sources: None,
                input: BindingInput::Canonical,
            },
        )
    }

    pub(super) fn bind_root(
        source: Option<&Field>,
        target: &FieldRef,
        context: BindingContext<'_>,
    ) -> Result<Self, AdaptationError> {
        let layout = match context.input {
            BindingInput::ParquetDecoder => BindingLayout::ScanRoot,
            BindingInput::Canonical | BindingInput::Orc => BindingLayout::Canonical,
        };
        Self::bind_with_layout(source, target, layout, context)
    }

    fn bind_with_layout(
        source: Option<&Field>,
        target: &FieldRef,
        layout: BindingLayout,
        context: BindingContext<'_>,
    ) -> Result<Self, AdaptationError> {
        // Resolve the physical field by ID before choosing its byte layout.
        // This preserves decoder storage even when struct members were reordered.
        let target = match source {
            Some(source) if layout.retain_leaf(source, target) => Arc::new(
                target
                    .as_ref()
                    .clone()
                    .with_data_type(source.data_type().clone()),
            ),
            _ => Arc::clone(target),
        };
        let kind = match source {
            None => match initial_default_field(context.table_schema, target_id(&target)?) {
                // The SDK expands {} to one empty slot per member. A present
                // parent default makes each child's own initial default visible.
                Some(field) if matches!(&field.initial_default, Some(Literal::Struct(value)) if value.fields().iter().all(Option::is_none)) =>
                {
                    let DataType::Struct(fields) = target.data_type() else {
                        return Err(corrupt(
                            "expected a struct carrier for an Iceberg struct default",
                        )
                        .into());
                    };
                    Adaptation::DefaultStruct(bind_struct_members(
                        &Fields::empty(),
                        fields,
                        layout.child(),
                        context,
                    )?)
                }
                Some(field) => Adaptation::InitialDefault(field),
                None if target.is_nullable() => Adaptation::TypedNull,
                None => Adaptation::RequiredMissing,
            },
            Some(source) => Self::bind_present(source, &target, layout.child(), context)?,
        };
        Ok(Self::new(target, kind))
    }

    fn new(target: FieldRef, kind: Adaptation) -> Self {
        // Equal types alone do not establish that all values come from
        // their original slots. Decide reuse only after binding every child.
        let can_reuse = match &kind {
            Adaptation::Leaf(IcebergPhysicalAdaptation::Identity) => true,
            Adaptation::Struct(children) => children.iter().enumerate().all(|(slot, member)| {
                member.source_slot == Some(slot) && member.adaptation.can_reuse
            }),
            Adaptation::List(child) | Adaptation::Map(child) => child.can_reuse,
            _ => false,
        };
        let needs_reachability = match &kind {
            Adaptation::Struct(children) | Adaptation::DefaultStruct(children) => children
                .iter()
                .any(|child| child.adaptation.needs_reachability),
            Adaptation::List(child) | Adaptation::Map(child) => child.needs_reachability,
            Adaptation::RequiredMissing | Adaptation::Orc(_) | Adaptation::Date(_) => true,
            _ => false,
        };
        Self {
            target,
            kind,
            needs_reachability,
            can_reuse,
        }
    }

    fn bind_present(
        source: &Field,
        target: &Field,
        child_layout: BindingLayout,
        context: BindingContext<'_>,
    ) -> Result<Adaptation, AdaptationError> {
        let physical = source.data_type();
        let desired = target.data_type();
        let BindingContext {
            table_schema,
            version,
            ..
        } = context;
        if matches!(context.input, BindingInput::Orc) && !desired.is_nested() {
            let id = target_id(target)?;
            let ty = table_schema
                .field_by_id(id)
                .and_then(|field| field.field_type.as_primitive_type())
                .ok_or_else(|| {
                    super::super::column_handle::unsupported(format!(
                        "unsupported ORC target field {id}"
                    ))
                })?;
            if let Some(scalar) = OrcScalar::bind(source, ty)? {
                return Ok(Adaptation::Orc(scalar));
            }
            // ORC BYTE and SHORT are signed Iceberg ints, including after promotion.
            if matches!(
                (physical, desired),
                (
                    DataType::Int8 | DataType::Int16,
                    DataType::Int32 | DataType::Int64
                )
            ) {
                return Ok(Adaptation::Leaf(
                    IcebergPhysicalAdaptation::RepresentationCast,
                ));
            }
        }
        let logical_variant = target
            .metadata()
            .get(NR_LOGICAL_TYPE_KEY)
            .and_then(|value| ValueLogicalType::from_metadata_value(value).ok())
            == Some(ValueLogicalType::Variant);
        if !matches!(context.input, BindingInput::Orc)
            && matches!(physical, DataType::Struct(_))
            && crate::schema_mapping::parquet_variant(source) != logical_variant
        {
            return Err(corrupt(format!(
                "Parquet VARIANT annotation differs from Iceberg field {}",
                target.name()
            ))
            .into());
        }
        Ok(match (physical, desired) {
            (DataType::Struct(source), DataType::Struct(target)) if !logical_variant => {
                Adaptation::Struct(bind_struct_members(source, target, child_layout, context)?)
            }
            (DataType::List(source), DataType::List(target))
            | (DataType::LargeList(source), DataType::LargeList(target)) => {
                Adaptation::List(Box::new(Self::bind_with_layout(
                    Some(bind_role(source, target, "list element")?),
                    target,
                    child_layout,
                    context,
                )?))
            }
            (DataType::FixedSizeList(source, n), DataType::FixedSizeList(target, m)) if n == m => {
                Adaptation::List(Box::new(Self::bind_with_layout(
                    Some(bind_role(source, target, "list element")?),
                    target,
                    child_layout,
                    context,
                )?))
            }
            (DataType::Map(source, s), DataType::Map(target, t)) if s == t => {
                // Unlike ordinary struct fields, map keys and values cannot
                // change slots even when both carry the same physical type.
                let (keys, values) = map_fields(source)?;
                let (target_keys, target_values) = map_fields(target)?;
                bind_role(keys, target_keys, "map key")?;
                bind_role(values, target_values, "map value")?;
                Adaptation::Map(Box::new(Self::bind_with_layout(
                    Some(source),
                    target,
                    child_layout,
                    context,
                )?))
            }
            (source, DataType::Timestamp(_, _))
                if source == &DataType::Date32
                    || matches!(source, DataType::Dictionary(_, value) if value.as_ref() == &DataType::Date32) =>
            {
                let id = target_id(target)?;
                let ty = table_schema
                    .field_by_id(id)
                    .and_then(|field| field.field_type.as_primitive_type())
                    .ok_or_else(|| {
                        corrupt(format!(
                            "missing Iceberg timestamp declaration for field {id}"
                        ))
                    })?;
                if version.is_none()
                    && matches!(ty, PrimitiveType::Timestamp | PrimitiveType::TimestampNs)
                {
                    return Err(super::super::column_handle::unsupported(
                        "Iceberg DATE promotion requires a pinned table format version",
                    )
                    .into());
                }
                let promotion = version.and_then(|v| DatePromotion::bind(v, &PrimitiveType::Date, ty))
                    .ok_or_else(|| AdaptationError::TypeMismatch {
                        field: target.name().clone(),
                        source: physical.clone(),
                        target: desired.clone(),
                        read_error: corrupt(format!("Iceberg field {id}: DATE can only evolve to an unzoned timestamp on a v3 table")),
                    })?;
                Adaptation::Date(promotion)
            }
            _ => {
                let adaptation = physical_adaptation(physical, desired, logical_variant).map_err(
                    |read_error| AdaptationError::TypeMismatch {
                        field: target.name().clone(),
                        source: physical.clone(),
                        target: desired.clone(),
                        read_error,
                    },
                )?;
                Adaptation::Leaf(adaptation)
            }
        })
    }

    /// Visit only leaf identities for which the scan consumes this file's
    /// values. A known ID under an unrelated physical parent is not a bound
    /// field and its counts cannot describe the target's NULL/default values.
    pub(super) fn visit_bound_leaf_ids(
        &self,
        visit: &mut impl FnMut(i32),
    ) -> Result<(), ConnectorError> {
        match &self.kind {
            Adaptation::Leaf(_) | Adaptation::Date(_) | Adaptation::Orc(_) => {
                visit_field_leaf_ids(&self.target, visit)
            }
            Adaptation::Struct(children) => {
                for child in children {
                    child.adaptation.visit_bound_leaf_ids(visit)?;
                }
                Ok(())
            }
            Adaptation::List(child) | Adaptation::Map(child) => child.visit_bound_leaf_ids(visit),
            Adaptation::Identity(_)
            | Adaptation::DefaultStruct(_)
            | Adaptation::InitialDefault(_)
            | Adaptation::TypedNull
            | Adaptation::RequiredMissing => Ok(()),
        }
    }

    pub(super) fn retained_heap_bytes(&self) -> usize {
        match &self.kind {
            Adaptation::Struct(children) | Adaptation::DefaultStruct(children) => {
                children.capacity() * size_of::<StructMember>()
                    + children
                        .iter()
                        .map(|child| child.adaptation.retained_heap_bytes())
                        .sum::<usize>()
            }
            Adaptation::List(child) | Adaptation::Map(child) => {
                size_of::<Self>() + child.retained_heap_bytes()
            }
            _ => 0,
        }
    }

    pub(super) fn missing_required(&self) -> Option<&str> {
        match &self.kind {
            Adaptation::RequiredMissing => Some(self.target.name()),
            Adaptation::Struct(children) | Adaptation::DefaultStruct(children) => children
                .iter()
                .find_map(|child| child.adaptation.missing_required()),
            Adaptation::List(child) | Adaptation::Map(child) => child.missing_required(),
            _ => None,
        }
    }

    pub(super) fn materialize(
        &self,
        source: &ArrayRef,
        path: &str,
        check_active: &mut dyn FnMut() -> Result<(), ConnectorError>,
    ) -> Result<ArrayRef, ConnectorError> {
        self.apply(Some(source), source.len(), None, path, check_active)
    }

    pub(super) fn materialize_default(
        &self,
        len: usize,
        path: &str,
        check_active: &mut dyn FnMut() -> Result<(), ConnectorError>,
    ) -> Result<ArrayRef, ConnectorError> {
        self.apply(None, len, None, path, check_active)
    }

    fn apply(
        &self,
        source: Option<&ArrayRef>,
        len: usize,
        reachable: Option<&NullBuffer>,
        path: &str,
        check_active: &mut dyn FnMut() -> Result<(), ConnectorError>,
    ) -> Result<ArrayRef, ConnectorError> {
        let source = match &self.kind {
            Adaptation::Identity(value) => {
                return partition_constant(value.as_ref(), &self.target, len);
            }
            Adaptation::DefaultStruct(children) => {
                let mut fields = Vec::with_capacity(children.len());
                let mut values = Vec::with_capacity(children.len());
                for member in children {
                    let value =
                        member
                            .adaptation
                            .apply(None, len, reachable, path, check_active)?;
                    fields.push(runtime_field(&member.adaptation.target, &value));
                    values.push(value);
                }
                return StructArray::try_new_with_length(fields.into(), values, None, len)
                    .map(|array| Arc::new(array) as ArrayRef)
                    .map_err(|error| {
                        corrupt(format!("iceberg default struct in {path}: {error}"))
                    });
            }
            Adaptation::InitialDefault(field) => {
                return materialize_initial_default(field, self.target.data_type(), len)
                    .map_err(|error| corrupt(format!("iceberg initial default: {error}")));
            }
            Adaptation::RequiredMissing => {
                if len != 0 && reachable.is_none_or(|mask| mask.null_count() < len) {
                    return Err(corrupt(format!(
                        "iceberg data file {path} is missing required field {} without an initial default",
                        self.target.name()
                    )));
                }
                return Ok(new_null_array(self.target.data_type(), len));
            }
            Adaptation::TypedNull => return Ok(new_null_array(self.target.data_type(), len)),
            _ => source.ok_or_else(|| corrupt("iceberg reader lost a bound field"))?,
        };
        // Name mapping and ORC field annotations belong to the binding
        // schema. The actual decoder array can have different child fields.
        if self.can_reuse && source.data_type() == self.target.data_type() {
            return Ok(Arc::clone(source));
        }
        let reachable = self
            .needs_reachability
            .then(|| NullBuffer::union(reachable, source.nulls()))
            .flatten();
        match &self.kind {
            Adaptation::Orc(scalar) => {
                scalar.apply(source, self.target.name(), path, reachable.as_ref())
            }
            Adaptation::Date(promotion) => promote_dates(
                source,
                *promotion,
                reachable.as_ref(),
                path,
                self.target.name(),
            ),
            Adaptation::Leaf(adaptation) => apply_adaptation(
                source,
                self.target.as_ref(),
                path,
                *adaptation,
                check_active,
            ),
            Adaptation::Struct(children) => {
                let structure = source
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| corrupt("iceberg reader lost a bound struct carrier"))?;
                let mut fields = Vec::with_capacity(children.len());
                let mut values = Vec::with_capacity(children.len());
                for member in children {
                    let value = member.adaptation.apply(
                        member.source_slot.map(|slot| structure.column(slot)),
                        len,
                        reachable.as_ref(),
                        path,
                        check_active,
                    )?;
                    fields.push(runtime_field(&member.adaptation.target, &value));
                    values.push(value);
                }
                StructArray::try_new_with_length(
                    fields.into(),
                    values,
                    structure.nulls().cloned(),
                    len,
                )
                .map(|array| Arc::new(array) as ArrayRef)
                .map_err(|error| corrupt(format!("iceberg nested struct in {path}: {error}")))
            }
            Adaptation::List(item) => {
                self.apply_list(item, source, reachable.as_ref(), path, check_active)
            }
            Adaptation::Map(entries) => {
                let map = source
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .ok_or_else(|| corrupt("iceberg reader lost a bound map carrier"))?;
                let values = Arc::new(map.entries().clone()) as ArrayRef;
                let mask = entries.offset_reachability(
                    values.len(),
                    map.value_offsets(),
                    reachable.as_ref(),
                );
                let output = entries.apply(
                    Some(&values),
                    values.len(),
                    mask.as_ref(),
                    path,
                    check_active,
                )?;
                let DataType::Map(_, sorted) = self.target.data_type() else {
                    unreachable!("map adaptation has a map target");
                };
                rebuild_container(
                    source,
                    DataType::Map(runtime_field(&entries.target, &output), *sorted),
                    output,
                    path,
                )
            }
            Adaptation::Identity(_)
            | Adaptation::DefaultStruct(_)
            | Adaptation::InitialDefault(_)
            | Adaptation::TypedNull
            | Adaptation::RequiredMissing => {
                unreachable!("absent fields have no physical carrier")
            }
        }
    }

    fn apply_list(
        &self,
        item: &FieldAdaptation,
        source: &ArrayRef,
        reachable: Option<&NullBuffer>,
        path: &str,
        check_active: &mut dyn FnMut() -> Result<(), ConnectorError>,
    ) -> Result<ArrayRef, ConnectorError> {
        let values;
        let mask;
        let wrap: fn(FieldRef) -> DataType;
        match self.target.data_type() {
            DataType::List(_) => {
                let list = downcast_list::<i32>(source)?;
                values = list.values();
                mask = item.offset_reachability(values.len(), list.value_offsets(), reachable);
                wrap = DataType::List;
            }
            DataType::LargeList(_) => {
                let list = downcast_list::<i64>(source)?;
                values = list.values();
                mask = item.offset_reachability(values.len(), list.value_offsets(), reachable);
                wrap = DataType::LargeList;
            }
            DataType::FixedSizeList(_, size) => {
                let list = source
                    .as_any()
                    .downcast_ref::<FixedSizeListArray>()
                    .ok_or_else(|| {
                        corrupt("iceberg reader lost a bound fixed-size list carrier")
                    })?;
                values = list.values();
                let mask = reachable.map(|reachable| {
                    let mut bits = BooleanBufferBuilder::new(values.len());
                    for row in 0..list.len() {
                        bits.append_n(*size as usize, reachable.is_valid(row));
                    }
                    NullBuffer::new(bits.finish())
                });
                let output = item.apply(
                    item.has_source().then_some(values),
                    values.len(),
                    mask.as_ref(),
                    path,
                    check_active,
                )?;
                return rebuild_container(
                    source,
                    DataType::FixedSizeList(runtime_field(&item.target, &output), *size),
                    output,
                    path,
                );
            }
            _ => unreachable!("list adaptation has a list target"),
        }
        let output = item.apply(
            item.has_source().then_some(values),
            values.len(),
            mask.as_ref(),
            path,
            check_active,
        )?;
        rebuild_container(
            source,
            wrap(runtime_field(&item.target, &output)),
            output,
            path,
        )
    }

    fn has_source(&self) -> bool {
        !matches!(
            self.kind,
            Adaptation::Identity(_)
                | Adaptation::DefaultStruct(_)
                | Adaptation::InitialDefault(_)
                | Adaptation::TypedNull
                | Adaptation::RequiredMissing
        )
    }

    /// Entries outside a sliced list or under a NULL parent are storage
    /// slots only. They cannot make a missing required value observable.
    fn offset_reachability<O: OffsetSizeTrait>(
        &self,
        values_len: usize,
        offsets: &[O],
        reachable: Option<&NullBuffer>,
    ) -> Option<NullBuffer> {
        if !self.needs_reachability {
            return None;
        }
        let start = offsets[0].as_usize();
        let end = offsets[offsets.len() - 1].as_usize();
        if reachable.is_none() && start == 0 && end == values_len {
            return None;
        }
        let mut bits = BooleanBufferBuilder::new(values_len);
        bits.append_n(start, false);
        for (row, window) in offsets.windows(2).enumerate() {
            bits.append_n(
                window[1].as_usize() - window[0].as_usize(),
                reachable.is_none_or(|mask| mask.is_valid(row)),
            );
        }
        bits.append_n(values_len - end, false);
        Some(NullBuffer::new(bits.finish()))
    }
}

fn promote_dates(
    source: &ArrayRef,
    promotion: DatePromotion,
    reachable: Option<&NullBuffer>,
    path: &str,
    name: &str,
) -> Result<ArrayRef, ConnectorError> {
    use arrow::array::{Date32Array, TimestampMicrosecondArray, TimestampNanosecondArray};
    let decoded;
    let source = if matches!(source.data_type(), DataType::Dictionary(_, _)) {
        decoded = arrow::compute::cast(source, &DataType::Date32)
            .map_err(|error| corrupt(format!("Iceberg DATE dictionary in {path}: {error}")))?;
        &decoded
    } else {
        source
    };
    let dates = source
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or_else(|| corrupt("Iceberg reader lost a DATE array"))?;
    let mut ticks = Vec::with_capacity(dates.len());
    for (row, &days) in dates.values().iter().enumerate() {
        // Retain validity (including required Map keys) and the original
        // offsets. The payload in an unreachable slot is never observed.
        if dates.is_null(row) || reachable.is_some_and(|mask| mask.is_null(row)) {
            ticks.push(0);
        } else {
            ticks.push(promotion.midnight(days).ok_or_else(|| corrupt(format!(
                "Iceberg field {name} in {path}: DATE {days} days overflows timestamp at midnight"
            )))?);
        }
    }
    let nulls = dates.nulls().cloned();
    Ok(match promotion {
        DatePromotion::Micros => Arc::new(TimestampMicrosecondArray::new(ticks.into(), nulls)),
        DatePromotion::Nanos => Arc::new(TimestampNanosecondArray::new(ticks.into(), nulls)),
    })
}

fn bind_struct_members(
    source: &Fields,
    target: &Fields,
    child_layout: BindingLayout,
    context: BindingContext<'_>,
) -> Result<Vec<StructMember>, AdaptationError> {
    let mut slots = HashMap::with_capacity(source.len());
    for (slot, field) in source.iter().enumerate() {
        if let Some(id) = field_id_for_arrow_field(field).map_err(corrupt)?
            && slots.insert(id, slot).is_some()
        {
            return Err(corrupt(format!("iceberg struct declares field id {id} twice")).into());
        }
    }
    target
        .iter()
        .map(|field| {
            let id = target_id(field)?;
            let source_slot = slots.get(&id).copied();
            let timestamp = matches!(context.input, BindingInput::Orc)
                && matches!(field.data_type(), DataType::Timestamp(_, _));
            if let Some(value) = context.sources.and_then(|sources| {
                sources.preferred_identity(id, source_slot.is_some(), timestamp)
            }) {
                return Ok(StructMember {
                    source_slot: None,
                    adaptation: FieldAdaptation::new(
                        Arc::clone(field),
                        Adaptation::Identity(value.clone()),
                    ),
                });
            }
            let adaptation = FieldAdaptation::bind_with_layout(
                source_slot.map(|slot| source[slot].as_ref()),
                field,
                child_layout,
                context,
            )?;
            Ok(StructMember {
                source_slot,
                adaptation,
            })
        })
        .collect()
}

fn target_id(target: &Field) -> Result<i32, ConnectorError> {
    field_id_for_arrow_field(target)
        .map_err(corrupt)?
        .ok_or_else(|| corrupt(format!("iceberg target field {} has no id", target.name())))
}

fn bind_role<'a>(
    source: &'a Field,
    target: &Field,
    role: &str,
) -> Result<&'a Field, ConnectorError> {
    let id = target_id(target)?;
    if field_id_for_arrow_field(source).map_err(corrupt)? != Some(id) {
        return Err(corrupt(format!(
            "iceberg {role} does not match field id {id}"
        )));
    }
    Ok(source)
}

fn map_fields(entries: &Field) -> Result<(&Field, &Field), ConnectorError> {
    if let DataType::Struct(fields) = entries.data_type()
        && let [key, value] = fields.as_ref()
    {
        return Ok((key, value));
    }
    Err(corrupt(
        "iceberg map entries must contain a key and a value",
    ))
}

fn runtime_field(target: &FieldRef, array: &ArrayRef) -> FieldRef {
    Arc::new(
        target
            .as_ref()
            .clone()
            .with_data_type(array.data_type().clone())
            .with_nullable(target.is_nullable() || array.null_count() > 0),
    )
}

fn rebuild_container(
    source: &ArrayRef,
    data_type: DataType,
    child: ArrayRef,
    path: &str,
) -> Result<ArrayRef, ConnectorError> {
    source
        .to_data()
        .into_builder()
        .data_type(data_type)
        .child_data(vec![child.to_data()])
        .build()
        .map(make_array)
        .map_err(|error| corrupt(format!("iceberg nested container in {path}: {error}")))
}

fn downcast_list<O: OffsetSizeTrait>(
    source: &ArrayRef,
) -> Result<&GenericListArray<O>, ConnectorError> {
    source
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| corrupt("iceberg reader lost a bound list carrier"))
}
