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

//! Logical construction demand from the Arrow shape, public payloads and
//! descriptors. The execution owner measures retained storage separately.

use super::{ArrayNormalizationStep, ArrayProjectionFailure, ArrayProjectionViolation};

fn dictionary_values(source: &dyn Array) -> Option<&ArrayRef> {
    use arrow_array::types::{
        Int8Type, Int16Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    };
    macro_rules! values {
        ($key:ty) => {
            source
                .as_any()
                .downcast_ref::<DictionaryArray<$key>>()
                .map(DictionaryArray::values)
        };
    }
    let DataType::Dictionary(key, _) = source.data_type() else {
        return None;
    };
    match key.as_ref() {
        DataType::Int8 => values!(Int8Type),
        DataType::Int16 => values!(Int16Type),
        DataType::Int32 => values!(Int32Type),
        DataType::Int64 => values!(Int64Type),
        DataType::UInt8 => values!(UInt8Type),
        DataType::UInt16 => values!(UInt16Type),
        DataType::UInt32 => values!(UInt32Type),
        DataType::UInt64 => values!(UInt64Type),
        _ => None,
    }
}
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, DictionaryArray};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, FieldRef};
use novarocks_scalar_types::{ArrowTypeDepth, ArrowTypeProfile};
use std::alloc::Layout;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArrayProjectionOpaqueBound {
    pub requests_upper: usize,
    pub bytes_upper: usize,
    pub work_upper: usize,
}
type Request<'a, E> = dyn FnMut(Layout) -> Result<(), E> + 'a;
type Opaque<'a, E> = dyn FnMut(ArrayProjectionOpaqueBound) -> Result<(), E> + 'a;
type Work<'a, E> = dyn FnMut(usize) -> Result<(), E> + 'a;

fn overflow() -> ArrayProjectionFailure {
    ArrayProjectionFailure::RequestArithmetic
}
fn add(a: usize, b: usize) -> Result<usize, ArrayProjectionFailure> {
    a.checked_add(b).ok_or_else(overflow)
}
fn mul(a: usize, b: usize) -> Result<usize, ArrayProjectionFailure> {
    a.checked_mul(b).ok_or_else(overflow)
}
fn array<T, E: From<ArrayProjectionFailure>>(
    n: usize,
    request: &mut Request<'_, E>,
) -> Result<(), E> {
    if n != 0 {
        request(
            Layout::array::<T>(n).map_err(|source| ArrayProjectionFailure::ArrayLayout {
                count: n,
                width: std::mem::size_of::<T>(),
                source,
            })?,
        )?;
    }
    Ok(())
}
fn arc<T, E: From<ArrayProjectionFailure>>(request: &mut Request<'_, E>) -> Result<(), E> {
    request(
        novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<T>())
            .map_err(|error| E::from(ArrayProjectionFailure::Layout(error)))?,
    )
}
fn clone_parameters<E: From<ArrayProjectionFailure>>(
    ty: &DataType,
    request: &mut Request<'_, E>,
    work: &mut Work<'_, E>,
    depth: ArrowTypeDepth,
) -> Result<(), E> {
    work(1)?;
    depth
        .check(ArrowTypeProfile::Value)
        .map_err(|error| E::from(ArrayProjectionFailure::ValueType(error)))?;
    if let DataType::Dictionary(key, value) = ty {
        request(Layout::new::<DataType>())?;
        request(Layout::new::<DataType>())?;
        let child = depth
            .encoding_child()
            .map_err(|error| E::from(ArrayProjectionFailure::ValueType(error)))?;
        clone_parameters(key, request, work, child)?;
        clone_parameters(value, request, work, child)?;
    }
    // Other container/scalar parameters share Arc-owned backing on DataType clone.
    Ok(())
}

pub fn observe_array_normalization_construction<E: From<ArrayProjectionFailure>>(
    step: ArrayNormalizationStep<'_>,
    request: &mut Request<'_, E>,
    opaque: &mut Opaque<'_, E>,
    work: &mut Work<'_, E>,
) -> Result<(), E> {
    match step {
        ArrayNormalizationStep::ValueWork { units } => work(units),
        ArrayNormalizationStep::ValueStructure { event, .. } => {
            use novarocks_value_arrays::{ByteLayout, control::ValueStructure};
            match event {
                ValueStructure::SharedOwner(layout) => request(layout),
                ValueStructure::ByteArray { layout, .. } => match layout {
                    ByteLayout::Utf8 => arc::<arrow_array::StringArray, E>(request),
                    ByteLayout::LargeUtf8 => arc::<arrow_array::LargeStringArray, E>(request),
                    ByteLayout::Binary => arc::<arrow_array::BinaryArray, E>(request),
                    ByteLayout::LargeBinary => arc::<arrow_array::LargeBinaryArray, E>(request),
                    ByteLayout::Utf8View => arc::<arrow_array::StringViewArray, E>(request),
                    ByteLayout::BinaryView => arc::<arrow_array::BinaryViewArray, E>(request),
                },
            }
        }

        ArrayNormalizationStep::OpaqueOperationFinished => work(0),
        ArrayNormalizationStep::InspectType(_) => work(1),
        ArrayNormalizationStep::InspectConstructionWork { units } => work(units),
        ArrayNormalizationStep::InspectField { source, name } => {
            work(add(add(source.name().len(), name.len())?, 1)?)
        }
        ArrayNormalizationStep::InspectDictionaryRows { row_count, .. } => work(row_count),
        ArrayNormalizationStep::RebuildChunkScaffolds { channels } => work(channels),
        ArrayNormalizationStep::CreateRecordBatchWrapper => {
            arc::<arrow_array::RecordBatch, E>(request)
        }
        ArrayNormalizationStep::CreateChunkColumns { channels } => {
            work(channels)?;
            array::<ArrayRef, E>(channels, request)
        }
        ArrayNormalizationStep::RebuildField { target, name, .. } => {
            work(name.len())?;
            array::<u8, E>(name.len(), request)?;
            clone_parameters(target, request, work, ArrowTypeDepth::ROOT)?;
            arc::<Field, E>(request)
        }
        ArrayNormalizationStep::RebuildType { source } => type_bound(source, opaque, work),
        ArrayNormalizationStep::RebuildArray { source, target, .. } => {
            array_bound(source, target, request, opaque, work, false)
        }
        ArrayNormalizationStep::SliceArray { source, .. } => {
            array_bound(source, source.data_type(), request, opaque, work, true)
        }
    }
}

fn type_bound<E: From<ArrayProjectionFailure>>(
    ty: &DataType,
    opaque: &mut Opaque<'_, E>,
    work: &mut Work<'_, E>,
) -> Result<(), E> {
    work(1)?;
    if let DataType::Union(fields, _) = ty {
        // Keep the shared projection of the public fields and field IDs.
        work(mul(fields.len(), 3)?)?;
        let requests =
            novarocks_scalar_types::owned_resources::arrow_union::from_iterator_requests(
                fields.len(),
            )
            .map_err(|source| E::from(ArrayProjectionFailure::UnionFields(source)))?;
        return opaque(ArrayProjectionOpaqueBound {
            requests_upper: add(requests.scratch_requests_upper, 1)?,
            bytes_upper: add(requests.scratch_bytes_upper, requests.final_arc.size())?,
            work_upper: mul(fields.len(), 3)?,
        });
    }
    let (elements, width) = match ty {
        DataType::Struct(fields) => (fields.len(), std::mem::size_of::<FieldRef>()),
        DataType::Dictionary(_, _) => (2, std::mem::size_of::<DataType>()),
        _ => (0, 0),
    };
    if elements == 0 {
        return Ok(());
    }
    opaque(ArrayProjectionOpaqueBound {
        requests_upper: elements,
        bytes_upper: mul(elements, width)?,
        work_upper: elements,
    })
}

#[derive(Clone, Copy)]
struct DataTypeGeometry {
    nodes: usize,
    physical_depth: usize,
}
fn datatype_geometry<E: From<ArrayProjectionFailure>>(
    ty: &DataType,
    work: &mut Work<'_, E>,
) -> Result<DataTypeGeometry, E> {
    let mut geometry = DataTypeGeometry {
        nodes: 0,
        physical_depth: 0,
    };
    super::visit_projection_nodes_observed(ty, |_, depth| {
        work(1)?;
        geometry.nodes = add(geometry.nodes, 1)?;
        geometry.physical_depth = geometry.physical_depth.max(depth.physical());
        Ok::<(), E>(())
    })?;
    Ok(geometry)
}
fn array_bound<E: From<ArrayProjectionFailure>>(
    source: &ArrayRef,
    target: &DataType,
    request: &mut Request<'_, E>,
    opaque: &mut Opaque<'_, E>,
    work: &mut Work<'_, E>,
    slice: bool,
) -> Result<(), E> {
    use arrow_array::{FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray};
    work(1)?;
    if !slice {
        if super::requires_default_validated_container(target) {
            return metadata_fallback(source, target, opaque, work, false);
        }
        let mut scratch_rows = 0usize;
        let mut scratch_masks = 0usize;
        let mut scratch_bytes = 0usize;
        let mut inspect_required = |field: &Field, array: &ArrayRef| -> Result<(), E> {
            work(1)?;
            if !field.is_nullable() {
                if let Some(dict) = array.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
                    if dict.values().null_count() != 0 {
                        scratch_rows = add(scratch_rows, array.len())?;
                        scratch_masks = add(scratch_masks, 1)?;
                        scratch_bytes = add(scratch_bytes, array.len().div_ceil(8))?;
                    }
                } else if matches!(
                    array.data_type(),
                    DataType::Union(_, _) | DataType::RunEndEncoded(_, _) | DataType::Null
                ) {
                    let mut nodes = 0;
                    let span = borrowed_array_span(
                        array.as_ref(),
                        ArrowTypeDepth::ROOT,
                        &mut nodes,
                        work,
                    )?;
                    scratch_rows = add(scratch_rows, mul(nodes, span)?)?;
                    scratch_masks = add(scratch_masks, nodes)?;
                    scratch_bytes = add(scratch_bytes, mul(nodes, span.div_ceil(8))?)?;
                }
            }
            Ok(())
        };
        match target {
            DataType::Struct(fields) => {
                let actual = source
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| {
                        E::from(ArrayProjectionFailure::Contract(
                            ArrayProjectionViolation::PhysicalWrapper,
                        ))
                    })?;
                array::<ArrayRef, E>(fields.len(), request)?;
                arc::<StructArray, E>(request)?;
                for (field, child) in fields.iter().zip(actual.columns()) {
                    inspect_required(field, child)?;
                }
            }
            DataType::Map(entries, _) => {
                let actual = source.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                    E::from(ArrayProjectionFailure::Contract(
                        ArrayProjectionViolation::PhysicalWrapper,
                    ))
                })?;
                array::<ArrayRef, E>(2, request)?;
                arc::<StructArray, E>(request)?;
                arc::<MapArray, E>(request)?;
                let DataType::Struct(fields) = entries.data_type() else {
                    return Err(E::from(ArrayProjectionFailure::Contract(
                        ArrayProjectionViolation::MapEntriesType,
                    )));
                };
                for (field, child) in fields.iter().zip(actual.entries().columns()) {
                    inspect_required(field, child)?;
                }
            }
            DataType::List(field) => {
                let actual = source.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                    E::from(ArrayProjectionFailure::Contract(
                        ArrayProjectionViolation::PhysicalWrapper,
                    ))
                })?;
                arc::<ListArray, E>(request)?;
                inspect_required(field, actual.values())?;
            }
            DataType::LargeList(field) => {
                let actual = source
                    .as_any()
                    .downcast_ref::<LargeListArray>()
                    .ok_or_else(|| {
                        E::from(ArrayProjectionFailure::Contract(
                            ArrayProjectionViolation::PhysicalWrapper,
                        ))
                    })?;
                arc::<LargeListArray, E>(request)?;
                inspect_required(field, actual.values())?;
            }
            DataType::FixedSizeList(field, _) => {
                let actual = source
                    .as_any()
                    .downcast_ref::<FixedSizeListArray>()
                    .ok_or_else(|| {
                        E::from(ArrayProjectionFailure::Contract(
                            ArrayProjectionViolation::PhysicalWrapper,
                        ))
                    })?;
                arc::<FixedSizeListArray, E>(request)?;
                inspect_required(field, actual.values())?;
            }
            _ => return metadata_fallback(source, target, opaque, work, false),
        }
        if scratch_masks != 0 {
            opaque(ArrayProjectionOpaqueBound {
                requests_upper: scratch_masks,
                bytes_upper: scratch_bytes,
                work_upper: scratch_rows,
            })?;
        }
        return Ok(());
    }
    metadata_fallback(source, target, opaque, work, true)
}
fn metadata_fallback<E: From<ArrayProjectionFailure>>(
    source: &ArrayRef,
    target: &DataType,
    opaque: &mut Opaque<'_, E>,
    work: &mut Work<'_, E>,
    slice: bool,
) -> Result<(), E> {
    let source_geometry = datatype_geometry(source.data_type(), work)?;
    let target_geometry = datatype_geometry(target, work)?;
    let nodes = source_geometry.nodes.max(target_geometry.nodes);
    let span = borrowed_array_span(source.as_ref(), ArrowTypeDepth::ROOT, &mut 0, work)?;
    // Project the public descriptors visited at each nesting level and
    // one logical validity mask per node.
    let layers = if slice {
        1
    } else {
        source_geometry
            .physical_depth
            .max(target_geometry.physical_depth)
    };
    let descriptors = mul(nodes, layers)?;
    let null_scratch = mul(nodes, span.div_ceil(8))?;
    opaque(ArrayProjectionOpaqueBound {
        requests_upper: add(descriptors, nodes)?,
        bytes_upper: add(
            mul(descriptors, std::mem::size_of::<ArrayData>())?,
            null_scratch,
        )?,
        work_upper: add(descriptors, mul(nodes, span)?)?,
    })
}

fn borrowed_array_span<E: From<ArrayProjectionFailure>>(
    source: &dyn Array,
    depth: ArrowTypeDepth,
    nodes: &mut usize,
    work: &mut Work<'_, E>,
) -> Result<usize, E> {
    use arrow_array::types::{Int16Type, Int64Type};
    use arrow_array::{
        FixedSizeListArray, LargeListArray, ListArray, MapArray, RunArray, StructArray, UnionArray,
    };
    work(1)?;
    *nodes = add(*nodes, 1)?;
    depth
        .check(ArrowTypeProfile::Value)
        .map_err(|error| E::from(ArrayProjectionFailure::ValueType(error)))?;
    let mut span = source.len();
    let mut child = |array: &dyn Array, depth: Result<ArrowTypeDepth, _>| -> Result<(), E> {
        let depth = depth.map_err(|error| E::from(ArrayProjectionFailure::ValueType(error)))?;
        span = span.max(borrowed_array_span(array, depth, nodes, work)?);
        Ok(())
    };
    if let Some(array) = source.as_any().downcast_ref::<StructArray>() {
        for array in array.columns() {
            child(array.as_ref(), depth.value_child())?;
        }
    } else if let Some(array) = source.as_any().downcast_ref::<MapArray>() {
        child(array.entries(), depth.map_entries())?;
    } else if let Some(array) = source.as_any().downcast_ref::<ListArray>() {
        child(array.values().as_ref(), depth.value_child())?;
    } else if let Some(array) = source.as_any().downcast_ref::<LargeListArray>() {
        child(array.values().as_ref(), depth.value_child())?;
    } else if let Some(array) = source.as_any().downcast_ref::<FixedSizeListArray>() {
        child(array.values().as_ref(), depth.value_child())?;
    } else if let Some(values) = dictionary_values(source) {
        child(values.as_ref(), depth.encoding_child())?;
    } else if let Some(array) = source.as_any().downcast_ref::<UnionArray>() {
        let DataType::Union(fields, _) = source.data_type() else {
            return Err(E::from(ArrayProjectionFailure::Contract(
                ArrayProjectionViolation::PhysicalWrapper,
            )));
        };
        for (id, _) in fields.iter() {
            child(array.child(id).as_ref(), depth.value_child())?;
        }
    } else if let Some(array) = source.as_any().downcast_ref::<RunArray<Int16Type>>() {
        child(array.values().as_ref(), depth.encoding_child())?;
    } else if let Some(array) = source.as_any().downcast_ref::<RunArray<Int32Type>>() {
        child(array.values().as_ref(), depth.encoding_child())?;
    } else if let Some(array) = source.as_any().downcast_ref::<RunArray<Int64Type>>() {
        child(array.values().as_ref(), depth.encoding_child())?;
    }
    Ok(span)
}

#[cfg(test)]
mod extent_failure_tests {
    use super::*;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    #[test]
    fn impossible_array_backing_preserves_geometry_and_never_calls_the_host() {
        for count in [usize::MAX, isize::MAX as usize / 8 + 1] {
            let failure = array::<u64, ArrayProjectionFailure>(count, &mut |_| {
                panic!("an impossible Layout must not reach the host")
            })
            .unwrap_err();
            assert!(
                matches!(failure, ArrayProjectionFailure::ArrayLayout { count: actual, width: 8, .. } if actual == count)
            );
            let fact = failure.failure_fact();
            assert_eq!(fact.class(), FailureClass::Representation);
            assert!(fact.resource().is_none());
            let extent = fact.representation().unwrap();
            assert_eq!(extent.required, u64::try_from(count as u128 * 8).ok());
            assert_eq!(extent.extent_limit, Some(isize::MAX as u64));
            assert_eq!(extent.representable_prefix, None);
            assert!(
                std::error::Error::source(&failure)
                    .unwrap()
                    .is::<std::alloc::LayoutError>()
            );
        }
        assert_eq!(
            ArrayProjectionFailure::RequestArithmetic
                .failure_fact()
                .class(),
            FailureClass::Resource
        );
        assert!(
            ArrayProjectionFailure::RequestArithmetic
                .failure_fact()
                .representation()
                .is_none()
        );
    }
}

#[cfg(test)]
mod actual_depth_geometry_tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn actual_geometry_follows_separate_encoding_occurrences_past_logical_depth() {
        let encoded_nodes = novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH - 1;
        let mut ty = DataType::Int32;
        for _ in 0..encoded_nodes {
            ty = DataType::List(Arc::new(Field::new(
                "item",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(ty)),
                true,
            )));
        }
        let geometry = datatype_geometry::<ArrayProjectionFailure>(&ty, &mut |_| Ok(())).unwrap();
        assert_eq!(geometry.nodes, 3 * encoded_nodes + 1);
        assert_eq!(geometry.physical_depth, 2 * encoded_nodes + 1);
    }
}
