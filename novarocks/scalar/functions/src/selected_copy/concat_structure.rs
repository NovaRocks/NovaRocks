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

//! Structural ports for the ONE pinned Arrow concat kernel. The caller keeps
//! its existing payload/accounting and independently verified complete types.
use super::{
    Block, CopyConstructionError, CopyError, CopyObservation, CopyOperationFacts, ScratchCoverage,
    WorkObservation, add, mul, preflight_original_concat_with_observation, take_host,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use novarocks_scalar_types::{ValueSchemaCreation, owned_resources::vec::original_resize_growth};
use std::{alloc::Layout, ops::Range};

#[derive(Debug)]
pub enum ConcatStructureFailure<H> {
    Construction(CopyConstructionError<H>),
    /// Original constructor-model source error, never a caller/host cause.
    Source(crate::array_projection::ArrayProjectionFailure),
    ValueType(novarocks_scalar_types::ValueTypeError),
}
impl<H> From<novarocks_scalar_types::ValueTypeError> for ConcatStructureFailure<H> {
    fn from(error: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::ValueType(error)
    }
}
impl<H> From<crate::array_projection::ArrayProjectionFailure> for ConcatStructureFailure<H> {
    fn from(source: crate::array_projection::ArrayProjectionFailure) -> Self {
        Self::Source(source)
    }
}
impl<H> From<CopyConstructionError<H>> for ConcatStructureFailure<H> {
    fn from(error: CopyConstructionError<H>) -> Self {
        Self::Construction(error)
    }
}
impl<H> From<CopyError> for ConcatStructureFailure<H> {
    fn from(error: CopyError) -> Self {
        Self::Construction(error.into())
    }
}

/// Bounds the live scratch requested by this module's flat concat preflight.
/// Use zero to include every layout, or the caller's allocation band minimum
/// to include only layouts at or above that size. The caller supplies any
/// allocator overhead and separate reference tables, scopes and output costs.
/// An unsupported layout returns None, without classifying the actual concat.
pub fn flat_concat_preflight_scratch_upper(
    carrier: &DataType,
    source_count: usize,
    min_allocation_bytes: usize,
) -> Result<Option<usize>, CopyError> {
    let dictionary = match carrier {
        DataType::Dictionary(keys, values)
            if keys.as_ref() == &DataType::Int32 && values.as_ref() == &DataType::Utf8 =>
        {
            true
        }
        DataType::Null | DataType::Boolean | DataType::Binary | DataType::Utf8View => false,
        other if other.primitive_width().is_some() => false,
        _ => return Ok(None),
    };
    if source_count < 2 {
        return Ok(Some(0));
    }
    let in_band = |layout: Layout| {
        if layout.size() >= min_allocation_bytes {
            layout.size()
        } else {
            0
        }
    };
    // preflight_concat_structure_construction builds the exact borrowed
    // reference table. full_child_selection keeps one exact Block table and
    // at most one fresh single-range Vec per source.
    let references = in_band(
        Layout::array::<&dyn Array>(source_count)
            .map_err(|cause| CopyError::layout::<&dyn Array>(source_count, cause))?,
    );
    let blocks = in_band(
        Layout::array::<Block>(source_count)
            .map_err(|cause| CopyError::layout::<Block>(source_count, cause))?,
    );
    let range = next_scratch_growth::<Range<usize>>(0)?;
    let selection = add(blocks, mul(source_count, in_band(range.1))?)?;
    let root = add(references, selection)?;
    if !dictionary {
        return Ok(Some(root));
    }

    // The dictionary path builds child_sources while the root tables remain
    // live. Only the final child reference table overlaps the second
    // full_child_selection for Utf8 values.
    let mut capacity = 0;
    let mut child_refs = 0;
    let mut growth_peak = 0;
    while capacity < source_count {
        let (requested_capacity, layout) = next_scratch_growth::<&dyn Array>(capacity)?;
        let next = in_band(layout);
        growth_peak = growth_peak.max(add(child_refs, next)?);
        child_refs = next;
        capacity = requested_capacity;
    }
    Ok(Some(add(
        root,
        growth_peak.max(add(child_refs, selection)?),
    )?))
}

fn next_scratch_growth<T>(capacity: usize) -> Result<(usize, Layout), CopyError> {
    let growth = original_resize_growth::<T>(capacity, capacity, add(capacity, 1)?)
        .map_err(|cause| CopyError::Control(crate::KernelFailure::from_domain(cause)))?;
    let layout = growth.requested_backing.ok_or(CopyError::Invalid(
        "concat scratch growth did not request an allocation",
    ))?;
    Ok((growth.requested_capacity, layout))
}

/// Inputs must already have the same fully checked execution declaration and
/// exact Arrow carrier. This borrowed check rejects a mismatch before quoting;
/// it does not infer semantics, normalize arrays or grant a writer capability.
/// The caller keeps temporary alive through its ONE original concat and loans
/// retained's finite marker to the result. Neither port includes payload fees.
pub fn preflight_concat_structure_construction<H>(
    sources: &[&ArrayRef],
    temporary: &mut ValueSchemaCreation<'_, H>,
    retained: &mut ValueSchemaCreation<'_, H>,
    observe: &mut impl FnMut(bool) -> Result<(), H>,
) -> Result<CopyOperationFacts, ConcatStructureFailure<H>> {
    let mut work = |boundary| observe(boundary).map_err(CopyConstructionError::Creator);
    work(true)?;
    let first = sources.first().ok_or(CopyError::Invalid(
        "typed concat requires a nonempty source table",
    ))?;
    for source in sources.iter().skip(1) {
        work(true)?;
        let same = novarocks_scalar_types::arrow_data_types_exact_observed::<
            ConcatStructureFailure<H>,
        >(source.data_type(), first.data_type(), || {
            work(false).map_err(ConcatStructureFailure::from)
        })?;
        if !same {
            return Err(CopyError::Invalid(
                "typed concat sources differ in their exact Arrow carrier",
            )
            .into());
        }
    }
    if sources.len() == 1 {
        // Original concat(one) calls its exact source's slice. Reuse the sole
        // source-based slice constructor model rather than pretending no new
        // wrappers exist. This is its conservative operation upper, not an
        // exact retained stock measurement; the finite result marker owns it.
        let mut bytes = 0;
        retained.with_request_ports(|request, opaque| {
            let mut request = |layout| {
                request(layout).map_err(|h| {
                    ConcatStructureFailure::Construction(CopyConstructionError::Creator(h))
                })
            };
            let mut opaque = |bound: crate::array_projection::ArrayProjectionOpaqueBound| {
                bytes = add(bytes, bound.bytes_upper)?;
                opaque(bound.bytes_upper).map_err(|h| {
                    ConcatStructureFailure::Construction(CopyConstructionError::Creator(h))
                })
            };
            let mut observe_units = |units| {
                work(true)?;
                for _ in 0..units {
                    work(false)?;
                }
                Ok::<_, ConcatStructureFailure<H>>(())
            };
            crate::array_projection::observe_array_normalization_construction(
                crate::array_projection::ArrayNormalizationStep::SliceArray {
                    source: first,
                    offset: 0,
                    length: first.len(),
                },
                &mut request,
                &mut opaque,
                &mut observe_units,
            )
        })?;
        return Ok(CopyOperationFacts::borrowed_slice(bytes)?);
    }
    let mut source_metadata = 0;
    for source in sources {
        source_metadata = add(
            source_metadata,
            crate::array_backing_geometry::copy_metadata_bytes_observed(
                source.as_ref(),
                &mut work,
            )?,
        )?;
    }
    work(true)?;
    temporary
        .observe_opaque_upper_bound(source_metadata)
        .map_err(CopyConstructionError::Creator)?;
    // This real model/preflight reference table is separate from the caller's
    // Vec<&ArrayRef> and Arrow concat_batches' own per-column reference table.
    temporary
        .request_layout(
            Layout::array::<&dyn Array>(sources.len())
                .map_err(|source| CopyError::layout::<&dyn Array>(sources.len(), source))?,
        )
        .map_err(CopyConstructionError::Creator)?;
    let mut refs = Vec::new();
    refs.try_reserve_exact(sources.len()).map_err(|source| {
        CopyError::Control(crate::KernelFailure::from_domain(
            crate::allocation_failure::AllocationRefusal::new(
                "copy concat reference table",
                source,
            ),
        ))
    })?;
    for source in sources {
        work(false)?;
        refs.push(source.as_ref());
    }
    let mut invoice = take_host::CopyInvoiceTotals::structural();
    temporary.with_request_ports(|request, _| {
        let mut request = |layout| request(layout).map_err(CopyConstructionError::Creator);
        let mut observation = CopyObservation(
            WorkObservation::Creator(&mut work),
            None,
            ScratchCoverage::RecursiveSelections,
            Some(&mut invoice),
            Some(&mut request),
        );
        preflight_original_concat_with_observation(&refs, &mut observation)
    })?;
    let scratch = invoice.temporary_metadata_upper()?;
    let result = invoice.result_metadata_upper();
    let facts = invoice.finish(source_metadata)?;
    work(true)?;
    temporary
        .observe_opaque_upper_bound(scratch)
        .map_err(CopyConstructionError::Creator)?;
    retained
        .observe_opaque_upper_bound(result)
        .map_err(CopyConstructionError::Creator)?;
    Ok(facts)
}

#[cfg(test)]
mod tests;
