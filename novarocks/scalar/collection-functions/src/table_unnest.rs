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

//! Longest-zip UNNEST over host-selected ranges. The host owns outer/LEFT assembly.
use arrow_array::{Array, ArrayRef, ListArray, MapArray, StructArray, make_array};
use arrow_data::transform::MutableArrayData;
use novarocks_functions::kernel_control::{compile_failure, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::selected_copy::{ExtendSegment, preflight_extend_multi};
use novarocks_functions::*;
use novarocks_scalar_types::CompileCheckpoints;
use std::{alloc::Layout, sync::Arc};

#[derive(Debug)]
struct Prepared {
    // Result ordinal -> (argument, child). Used by the host's page sizing pass.
    sources: Vec<(usize, usize)>,
    contract: Arc<TableCallContract>,
}
pub(super) fn prepare(
    contract: Arc<TableCallContract>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Arc<dyn PreparedTableKernel>, KernelFailure> {
    let mut sources = Vec::new();
    work.flush().map_err(compile_failure)?;
    sources
        .try_reserve_exact(contract.result_types().len())
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    for (index, argument) in contract.argument_types().enumerate() {
        work.step().map_err(compile_failure)?;
        let fields = super::table_unnest_owner::element_columns(argument)
            .map_err(|_| invalid("UNNEST requires canonical List or Map channels"))?;
        for child in 0..fields.width {
            work.step().map_err(compile_failure)?;
            sources.push((index, child));
        }
    }
    if sources.is_empty() || sources.len() != contract.result_types().len() {
        return Err(invalid("UNNEST requires its complete projected relation"));
    }
    work.flush().map_err(compile_failure)?;
    let result: Arc<dyn PreparedTableKernel> = Arc::new(Prepared { contract, sources });
    work.flush().map_err(compile_failure)?;
    Ok(result)
}
impl PreparedTableKernel for Prepared {
    fn contract(&self) -> &Arc<TableCallContract> {
        &self.contract
    }
    fn expansion_lengths(
        &self,
        arguments: &[ArrayRef],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Vec<usize>, KernelFailure> {
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(control);
        let result = (|| {
            let parents = arguments
                .first()
                .ok_or_else(|| invalid("UNNEST requires collection arguments"))?
                .len();
            let mut lengths = reserve(parents, &mut work)?;
            lengths.resize(parents, 0);
            for argument in arguments {
                let source = Source::new(argument)?;
                for (parent, length) in lengths.iter_mut().enumerate() {
                    *length = (*length).max(source.range(parent)?.1);
                    work.step()?;
                }
                work.step()?;
            }
            Ok(lengths)
        })();
        finish(work, result)
    }

    fn expansion_source<'a>(
        &self,
        arguments: &'a [ArrayRef],
        result: usize,
        parent: usize,
        position: usize,
    ) -> Result<Option<(&'a ArrayRef, usize)>, KernelFailure> {
        let &(index, child) = self
            .sources
            .get(result)
            .ok_or_else(|| invalid("unknown UNNEST field"))?;
        let source = Source::new(
            arguments
                .get(index)
                .ok_or_else(|| invalid("missing UNNEST argument"))?,
        )?;
        let (start, len) = source.range(parent)?;
        let values = source
            .fields
            .get(child)
            .ok_or_else(|| invalid("missing UNNEST child"))?;
        if position >= len
            || source
                .rows
                .is_some_and(|rows| rows.is_null(start + position))
        {
            return Ok(None);
        }
        Ok(Some((values, start + position)))
    }
    fn expand(
        &self,
        arguments: &[ArrayRef],
        ranges: &[ExpansionRange],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<[ArrayRef]>, KernelFailure> {
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(control);
        let result = expand_columns(arguments, ranges, self.sources.len(), &mut work);
        finish(work, result)
    }
}

fn finish<T>(
    work: EvaluationCheckpoints<'_>,
    result: Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    if result.as_ref().is_err_and(|cause| {
        cause.is_interruption()
            || novarocks_functions::collection_arrow::is_extension_failure(cause)
    }) {
        return result;
    }
    work.finish()?;
    result
}
fn reserve<T>(count: usize, work: &mut EvaluationCheckpoints<'_>) -> Result<Vec<T>, KernelFailure> {
    Layout::array::<T>(count).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let mut output = Vec::new();
    if output.try_reserve_exact(count).is_err() {
        return Err(KernelFailure::ResourceExhausted);
    }
    work.flush()?;
    Ok(output)
}
fn boxed<T>(
    input: Vec<T>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Box<[T]>, KernelFailure> {
    work.flush()?;
    let output = input.into_boxed_slice();
    work.flush()?;
    Ok(output)
}
/// Offsets count items, including for maps where both fields use the same item.
struct Source<'a> {
    parent: &'a dyn Array,
    offsets: &'a [i32],
    fields: &'a [ArrayRef],
    rows: Option<&'a StructArray>,
}
impl<'a> Source<'a> {
    fn new(argument: &'a ArrayRef) -> Result<Self, KernelFailure> {
        if let Some(list) = argument.as_any().downcast_ref::<ListArray>() {
            let rows = list.values().as_any().downcast_ref::<StructArray>();
            let fields = match rows {
                Some(rows) => rows.columns(),
                None => std::slice::from_ref(list.values()),
            };
            Ok(Self {
                parent: list,
                offsets: list.value_offsets(),
                fields,
                rows,
            })
        } else if let Some(map) = argument.as_any().downcast_ref::<MapArray>() {
            Ok(Self {
                parent: map,
                offsets: map.value_offsets(),
                fields: map.entries().columns(),
                rows: None,
            })
        } else {
            Err(invalid("UNNEST source must be a ListArray or MapArray"))
        }
    }
    fn range(&self, parent: usize) -> Result<(usize, usize), KernelFailure> {
        if parent >= self.parent.len() {
            return Err(invalid("UNNEST parent is outside its source"));
        }
        if self.parent.is_null(parent) {
            return Ok((0, 0));
        }
        let offsets = self.offsets;
        let start =
            usize::try_from(offsets[parent]).map_err(|_| invalid("UNNEST offset is negative"))?;
        let end = usize::try_from(offsets[parent + 1])
            .map_err(|_| invalid("UNNEST offset is negative"))?;
        if end < start
            || end
                > self
                    .rows
                    .map_or_else(|| self.fields[0].len(), |rows| rows.len())
        {
            return Err(invalid("UNNEST range is outside child values"));
        }
        Ok((start, end - start))
    }
}

fn expand_columns(
    arguments: &[ArrayRef],
    ranges: &[ExpansionRange],
    width: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Box<[ArrayRef]>, KernelFailure> {
    let mut columns = reserve(width, work)?;
    let mut segments = reserve(ranges.len(), work)?;
    for argument in arguments {
        let source = Source::new(argument)?;
        segments.clear();
        let mut rows = 0usize;
        for range in ranges {
            let (start, length) = source.range(range.parent)?;
            let copied = length.saturating_sub(range.start).min(range.len);
            let offset = start + range.start.min(length);
            // Split the requested page once for all fields. A NULL row can
            // hide non-NULL child data, so never copy through its position.
            let mut segment = ExtendSegment {
                source: 0,
                start: offset,
                len: 0,
                repeats: 1,
                nulls: 0,
            };
            if let Some(rows) = source.rows.filter(|rows| rows.null_count() != 0) {
                for index in offset..offset + copied {
                    work.step()?;
                    if rows.is_null(index) {
                        segment.nulls += 1;
                    } else {
                        if segment.nulls > 0 {
                            append_segment(&mut segments, segment, work)?;
                            segment = ExtendSegment {
                                source: 0,
                                start: index,
                                len: 0,
                                repeats: 1,
                                nulls: 0,
                            };
                        }
                        segment.len += 1;
                    }
                }
            } else {
                segment.len = copied;
            }
            segment.nulls += range.len - copied;
            append_segment(&mut segments, segment, work)?;
            rows = rows
                .checked_add(range.len)
                .ok_or(KernelFailure::ResourceExhausted)?;
            work.step()?;
        }
        for field in source.fields {
            columns.push(copy_page(field, &segments, rows, work)?);
        }
    }
    boxed(columns, work)
}

fn append_segment(
    segments: &mut Vec<ExtendSegment>,
    segment: ExtendSegment,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    if segments.len() == segments.capacity() {
        work.flush()?;
        segments
            .try_reserve(1)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        work.flush()?;
    }
    segments.push(segment);
    Ok(())
}

fn copy_page(
    field: &ArrayRef,
    segments: &[ExtendSegment],
    rows: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    work.flush()?;
    preflight_extend_multi(&[field.as_ref()], segments, rows, |opaque| {
        if opaque { work.flush() } else { work.step() }
    })
    .map_err(|cause| cause.into_kernel())?;
    work.flush()?;
    let data = field.to_data();
    work.flush()?;
    let mut mutable = MutableArrayData::new(vec![&data], true, rows);
    work.flush()?;
    for segment in segments {
        let mut position = segment.start;
        let end = position + segment.len;
        while position < end {
            let count = (end - position).min(256);
            work.flush()?;
            mutable
                .try_extend(0, position, position + count)
                .map_err(extension_failure)?;
            work.advance(count)?;
            position += count;
        }
        let mut nulls = segment.nulls;
        while nulls != 0 {
            let count = nulls.min(256);
            work.flush()?;
            mutable.try_extend_nulls(count).map_err(extension_failure)?;
            work.advance(count)?;
            nulls -= count;
        }
    }
    work.flush()?;
    let output = make_array(mutable.freeze());
    work.flush()?;
    Ok(output)
}

fn extension_failure(source: arrow_schema::ArrowError) -> KernelFailure {
    novarocks_functions::collection_arrow::arrow_failure(
        "unnest",
        novarocks_functions::collection_arrow::ArrowSite::Extend,
        source,
    )
}

#[cfg(test)]
mod extension_failure_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn actual_extension_failure_wins_without_a_completion_checkpoint() {
        struct RefuseCompletion(AtomicUsize);
        impl KernelEvaluationControl for RefuseCompletion {
            fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Err(KernelFailure::Cancelled)
            }
            fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
                self.checkpoint(0)
            }
        }
        let values = arrow_array::Int32Array::from(vec![1]);
        let data = values.to_data();
        let mut mutable = MutableArrayData::new(vec![&data], true, 1);
        let source = mutable.try_extend(0, 0, 2).unwrap_err();
        let cause = novarocks_functions::collection_arrow::arrow_failure(
            "unnest",
            novarocks_functions::collection_arrow::ArrowSite::Extend,
            source,
        );
        let control = RefuseCompletion(AtomicUsize::new(0));
        let result = finish::<()>(EvaluationCheckpoints::new(&control), Err(cause.clone()));
        assert_eq!(result.unwrap_err(), cause);
        assert_eq!(control.0.load(Ordering::Relaxed), 0);
    }
}
