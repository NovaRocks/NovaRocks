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

//! Geometry and typed construction for grouped writer statistics.

use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use novarocks_failure_types::{BoundedDetail, FailureClass, FailureFact, FailureProjection};
#[derive(Debug)]
struct UnpivotContractFailure(BoundedDetail);
impl std::fmt::Display for UnpivotContractFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for UnpivotContractFailure {}
impl FailureProjection for UnpivotContractFailure {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Invariant,
            crate::runtime::task::ExecutionReason::UnpivotContract.reason(),
        )
    }
}
pub(super) fn unpivot_contract(detail: impl std::fmt::Display) -> ExecutionFailure {
    ExecutionFailure::from_domain(UnpivotContractFailure(BoundedDetail::truncating_display(
        detail,
    )))
}
pub(super) fn unpivot_arrow(source: arrow::error::ArrowError) -> ExecutionFailure {
    ExecutionFailure::from_domain(WriterArrayFailure::Encoding(source))
}
use arrow::error::ArrowError;
#[derive(Debug)]
enum WriterArrayFailure {
    Encoding(ArrowError),
}
impl std::fmt::Display for WriterArrayFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self::Encoding(source) = self;
        source.fmt(f)
    }
}
impl std::error::Error for WriterArrayFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        let Self::Encoding(source) = self;
        Some(source)
    }
}
impl novarocks_failure_types::FailureProjection for WriterArrayFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use novarocks_failure_types::{
            FailureClass, FailureFact, RepresentationBoundary, RepresentationFacts,
            RepresentationLayout, domain,
        };
        let layout = |code| RepresentationLayout {
            domain: domain::EXECUTION,
            code: std::num::NonZeroU16::new(code).unwrap(),
        };
        match self {
            Self::Encoding(ArrowError::MemoryError(_)) => FailureFact::new(
                FailureClass::Resource,
                ExecutionReason::UnpivotIpcMemory.reason(),
            ),
            Self::Encoding(ArrowError::OffsetOverflowError(required)) => FailureFact::new(
                FailureClass::Representation,
                ExecutionReason::UnpivotIpcOffset.reason(),
            )
            .with_representation(RepresentationFacts {
                boundary: RepresentationBoundary::SingleOutput,
                layout: layout(10),
                required: u64::try_from(*required).ok(),
                extent_limit: None,
                representable_prefix: None,
            }),
            Self::Encoding(ArrowError::IoError(..) | ArrowError::ExternalError(_)) => {
                FailureFact::new(
                    FailureClass::Unexpected,
                    ExecutionReason::UnpivotIpcUnexpected.reason(),
                )
            }
            Self::Encoding(_) => FailureFact::new(
                FailureClass::Invariant,
                ExecutionReason::UnpivotIpcShape.reason(),
            ),
        }
    }
}

#[derive(Debug)]
struct UnpivotExtensionFailure(arrow::error::ArrowError);
impl std::fmt::Display for UnpivotExtensionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unpivot array extension failed: {}", self.0)
    }
}
impl std::error::Error for UnpivotExtensionFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}
impl FailureProjection for UnpivotExtensionFailure {
    fn failure_fact(&self) -> FailureFact {
        use crate::runtime::task::ExecutionReason;
        let (class, reason) = match &self.0 {
            arrow::error::ArrowError::MemoryError(_) => (
                FailureClass::Resource,
                ExecutionReason::UnpivotExtensionAllocation,
            ),
            _ => (FailureClass::Invariant, ExecutionReason::UnpivotExtension),
        };
        FailureFact::new(class, reason.reason())
    }
}
fn unpivot_extension_failure(source: arrow::error::ArrowError) -> ExecutionFailure {
    ExecutionFailure::from_domain(UnpivotExtensionFailure(source))
}

use arrow::array::{Array, ArrayRef, make_array};
use arrow_data::transform::MutableArrayData;

use novarocks_functions::array_projection::ArrayNormalizationStep;
use novarocks_local_program::SlotId;

/// A borrowed layout of one writer-statistics batch. The variables are the
/// six independent i32 offset extents (IDs, blob, body, map entries, keys and
/// values). The actual Arrow construction owners separately fund new backing
/// and the allocation overlap before constructing the chosen prefix.
#[derive(Clone, Copy, Default)]
pub(crate) struct StatisticsBatchLayout {
    pub(crate) ids: usize,
    pub(crate) blob_bytes: usize,
    pub(crate) body_bytes: usize,
    pub(crate) entries: usize,
    pub(crate) key_bytes: usize,
    pub(crate) value_bytes: usize,
}

impl StatisticsBatchLayout {
    pub(crate) fn add(&mut self, next: Self) -> ExecutionResult<()> {
        let sum = |left: usize, right: usize| {
            left.checked_add(right)
                .ok_or(novarocks_functions::KernelFailure::ResourceExhausted)
        };
        self.ids = sum(self.ids, next.ids)?;
        self.blob_bytes = sum(self.blob_bytes, next.blob_bytes)?;
        self.body_bytes = sum(self.body_bytes, next.body_bytes)?;
        self.entries = sum(self.entries, next.entries)?;
        self.key_bytes = sum(self.key_bytes, next.key_bytes)?;
        self.value_bytes = sum(self.value_bytes, next.value_bytes)?;
        Ok(())
    }

    pub(crate) fn representable(self) -> bool {
        [
            self.ids,
            self.blob_bytes,
            self.body_bytes,
            self.entries,
            self.key_bytes,
            self.value_bytes,
        ]
        .into_iter()
        .all(|extent| i32::try_from(extent).is_ok())
    }

    pub(crate) fn bytes(self, rows: usize) -> ExecutionResult<usize> {
        let count = |n: usize| n.checked_add(1)?.checked_mul(size_of::<i32>());
        let size = || {
            // Root row kind, target, count and three verification counts,
            // and the nullable fixed-width verification fingerprint.
            let fixed_width =
                size_of::<i8>() + size_of::<i32>() + 4 * size_of::<i64>() + size_of::<[u8; 16]>();
            let fixed_values = rows.checked_mul(fixed_width)?;
            // List, blob, body, properties and the nullable fragment column.
            let top_offsets = count(rows)?.checked_mul(5)?;
            let map_offsets = count(self.entries)?.checked_mul(2)?;
            let validity = rows.div_ceil(8).checked_mul(
                novarocks_connector_api::connector::write_stack::ROOT_WRITE_RESULT_COLUMN_COUNT - 1,
            )?;
            fixed_values
                .checked_add(top_offsets)?
                .checked_add(map_offsets)?
                .checked_add(validity)?
                .checked_add(self.ids.checked_mul(size_of::<i32>())?)?
                .checked_add(self.blob_bytes)?
                .checked_add(self.body_bytes)?
                .checked_add(self.key_bytes)?
                .checked_add(self.value_bytes)
        };
        size().ok_or_else(|| novarocks_functions::KernelFailure::ResourceExhausted.into())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Segment {
    pub(crate) mapping_index: usize,
    pub(crate) input_offset: usize,
    pub(crate) len: usize,
}

pub(crate) fn visit_flattened_segments(
    start: usize,
    len: usize,
    input_rows: usize,
    mut emit: impl FnMut(Segment),
) {
    // Mapping-major traversal is the original array algorithm; the relational
    // contract deliberately exposes no output ordering guarantee.
    let mut cursor = start;
    let end = start + len;
    while cursor < end {
        let mapping_index = cursor / input_rows;
        let input_offset = cursor % input_rows;
        let segment_len = (input_rows - input_offset).min(end - cursor);
        emit(Segment {
            mapping_index,
            input_offset,
            len: segment_len,
        });
        cursor += segment_len;
    }
}

/// Actual multi-source MutableArrayData operation. This preserves the original
/// new(refs, true, capacity)/ordered extend/freeze body, and uses the sole
/// functions selection/invoice author before its opaque allocations.
pub(crate) fn concat_owned_with_construction(
    parts: Vec<ArrayRef>,
    output_slot_id: SlotId,
    temporary: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
    retained: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
    control: &dyn novarocks_functions::KernelEvaluationControl,
) -> ExecutionResult<ArrayRef> {
    use crate::exec::pipeline::operator::input_construction::ConstructionFailure;
    use novarocks_functions::selected_copy::{
        ExtendSegment, preflight_extend_multi_structure_construction,
    };
    use novarocks_scalar_types::ValueSchemaCreation;
    use std::alloc::Layout;
    let capacity = parts
        .iter()
        .try_fold(0usize, |sum, part| sum.checked_add(part.len()))
        .ok_or(novarocks_functions::KernelFailure::ResourceExhausted)?;
    let mut source_refs = unpivot_vec::<&dyn Array>(parts.len(), temporary)?;
    let mut segments = unpivot_vec::<ExtendSegment>(parts.len(), temporary)?;
    for (source, part) in parts.iter().enumerate() {
        control.checkpoint(1)?;
        source_refs.push(part.as_ref());
        segments.push(ExtendSegment {
            source,
            start: 0,
            len: part.len(),
            repeats: 1,
            nulls: 0,
        });
    }
    let mut temporary_request = |layout| temporary.request(layout);
    let mut temporary_opaque = |bytes| temporary.observe_opaque_upper_bound(bytes);
    let mut retained_request = |layout| retained.request(layout);
    let mut retained_opaque = |bytes| retained.observe_opaque_upper_bound(bytes);
    let mut temporary_creation = ValueSchemaCreation::new(
        temporary.storage_lifetime(),
        &mut temporary_request,
        &mut temporary_opaque,
    );
    let mut retained_creation = ValueSchemaCreation::new(
        retained.storage_lifetime(),
        &mut retained_request,
        &mut retained_opaque,
    );
    let mut work = |boundary: bool| {
        temporary.observe(
            0,
            &[],
            ArrayNormalizationStep::InspectConstructionWork {
                units: usize::from(!boundary),
            },
        )
    };
    preflight_extend_multi_structure_construction(
        &source_refs,
        &segments,
        capacity,
        &mut temporary_creation,
        &mut retained_creation,
        &mut work,
    )
    .map_err(unpivot_copy_failure)?;
    // to_data and its Vec belong to this actual operation, separately from the
    // observed preflight's own exact scratch; no new payload is hydrated.
    let mut data = unpivot_vec::<arrow_data::ArrayData>(parts.len(), temporary)?;
    for part in &parts {
        control.checkpoint(0)?;
        data.push(part.to_data());
        control.checkpoint(0)?;
    }
    temporary.request(
        Layout::array::<&arrow_data::ArrayData>(data.len())
            .map_err(|_| novarocks_functions::KernelFailure::ResourceExhausted)?,
    )?;
    let mut refs = Vec::new();
    refs.try_reserve_exact(data.len())
        .map_err(|_| novarocks_functions::KernelFailure::ResourceExhausted)?;
    refs.extend(data.iter());
    control.checkpoint(0)?;
    let mut output = MutableArrayData::new(refs, true, capacity);
    control.checkpoint(0)?;
    for (index, part) in parts.iter().enumerate() {
        control.checkpoint(0)?;
        output
            .try_extend(index, 0, part.len())
            .map_err(unpivot_extension_failure)?;
        control.checkpoint(0)?;
    }
    control.checkpoint(0)?;
    let output = make_array(output.freeze());
    control.checkpoint(0)?;
    if output.len() != capacity {
        return Err(ConstructionFailure::InvalidSource(format!(
            "unpivot output slot {output_slot_id} materialization produced {} rows, expected {capacity}", output.len()
        )).into());
    }
    Ok(output)
}

pub(crate) fn unpivot_vec<T>(
    count: usize,
    owner: &dyn crate::exec::pipeline::operator::input_construction::InputConstructionOwner,
) -> ExecutionResult<Vec<T>> {
    let layout = std::alloc::Layout::array::<T>(count)
        .map_err(|_| novarocks_functions::KernelFailure::ResourceExhausted)?;
    if layout.size() != 0 {
        owner.request(layout)?;
    }
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| novarocks_functions::KernelFailure::ResourceExhausted)?;
    Ok(values)
}

pub(crate) fn unpivot_copy_failure(
    failure: novarocks_functions::selected_copy::CopyConstructionError<
        crate::exec::pipeline::operator::input_construction::ConstructionFailure,
    >,
) -> crate::runtime::task::ExecutionFailure {
    use crate::exec::pipeline::operator::input_construction::ConstructionFailure;
    use novarocks_functions::selected_copy::CopyConstructionError;
    match failure {
        CopyConstructionError::Creator(cause) => cause.into(),
        CopyConstructionError::Resource(cause) => ConstructionFailure::Resource(cause).into(),
        CopyConstructionError::Copy(cause) => cause.into_kernel().into(),
    }
}

#[cfg(test)]
mod extension_failure_tests {
    use super::*;
    use std::error::Error;

    #[test]
    fn extension_failure_retains_actual_arrow_source_without_ipc_size_facts() {
        let values = arrow::array::Int32Array::from(vec![1]);
        let data = values.to_data();
        let mut output = MutableArrayData::new(vec![&data], true, 1);
        let actual = output.try_extend(0, 0, 2).unwrap_err();
        let original_display = actual.to_string();
        let failure = UnpivotExtensionFailure(actual);
        let fact = failure.failure_fact();
        assert_eq!(fact.class(), FailureClass::Invariant);
        assert_eq!(fact.reason().code(), 616);
        assert_eq!(fact.representation(), None);
        assert_eq!(fact.resource(), None);
        let source = failure.source().unwrap();
        assert!(source.downcast_ref::<arrow::error::ArrowError>().is_some());
        assert_eq!(source.to_string(), original_display);
        let execution = ExecutionFailure::from_domain(failure);
        assert_eq!(execution.failure_fact(), fact);
    }
}
