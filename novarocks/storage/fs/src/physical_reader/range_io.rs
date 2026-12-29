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

use std::num::NonZeroUsize;
use std::ops::Range;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};

use super::chunk_reader::BoundChunkReader;
use crate::{FileError, FileErrorKind, FileReaderOptions, FileResult};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CoalescedRange {
    pub(crate) range: Range<u64>,
    pub(crate) requests: Vec<usize>,
}

pub(crate) fn coalesce_ranges(
    ranges: &[Range<u64>],
    file_size: u64,
    options: FileReaderOptions,
) -> FileResult<Vec<CoalescedRange>> {
    let mut order = (0..ranges.len()).collect::<Vec<_>>();
    order.sort_by_key(|index| (ranges[*index].start, ranges[*index].end));
    let mut groups: Vec<CoalescedRange> = Vec::new();
    for index in order {
        let range = &ranges[index];
        if range.start >= range.end || range.end > file_size {
            return Err(FileError::new(
                FileErrorKind::Corrupt,
                format!(
                    "decoder input range [{}, {}) is invalid for file length {file_size}",
                    range.start, range.end
                ),
            ));
        }
        if options.coalesce_reads
            && let Some(last) = groups.last_mut()
            && range.start <= last.range.end.saturating_add(options.coalesce_max_gap)
            && (range.end.max(last.range.end) - last.range.start <= options.coalesce_max_bytes
                || (range.start >= last.range.start && range.end <= last.range.end))
        {
            last.range.end = last.range.end.max(range.end);
            last.requests.push(index);
            continue;
        }
        groups.push(CoalescedRange {
            range: range.clone(),
            requests: vec![index],
        });
    }
    Ok(groups)
}

pub(crate) fn read_decoder_ranges(
    reader: &BoundChunkReader,
    ranges: &[Range<u64>],
    options: FileReaderOptions,
) -> FileResult<Vec<Bytes>> {
    let groups = coalesce_ranges(ranges, reader.file_size(), options)?;
    let mut output = vec![None; ranges.len()];
    for group in groups {
        let length = group_length(&group)?;
        let bytes = if is_exact(&group, ranges) {
            reader.read_bytes(group.range.start, length)?
        } else {
            reader.read_backing_bytes(group.range.start, length)?
        };
        fill_group(&mut output, ranges, &group, &bytes)?;
    }
    filled(output)
}

/// Awaited [`read_decoder_ranges`]. Fetch independent merged groups concurrently
/// and hand back the bytes in the decoder's original range order.
/// The first error drops the groups still in flight, which stops their
/// requests. Their backing stays with each physical read until it exits.
pub(crate) async fn read_decoder_ranges_async(
    reader: &BoundChunkReader,
    ranges: &[Range<u64>],
    options: FileReaderOptions,
) -> FileResult<Vec<Bytes>> {
    read_buffered_ranges(reader, ranges, options, reader.range_concurrency()).await
}

async fn read_buffered_ranges(
    reader: &BoundChunkReader,
    ranges: &[Range<u64>],
    options: FileReaderOptions,
    concurrency: NonZeroUsize,
) -> FileResult<Vec<Bytes>> {
    let groups = coalesce_ranges(ranges, reader.file_size(), options)?;
    let fetched: Vec<(CoalescedRange, Bytes)> =
        stream::iter(groups.into_iter().map(|group| async move {
            let length = group_length(&group)?;
            let bytes = if is_exact(&group, ranges) {
                reader.read_bytes_async(group.range.start, length).await?
            } else {
                reader
                    .read_backing_bytes_async(group.range.start, length)
                    .await?
            };
            Ok::<_, FileError>((group, bytes))
        }))
        .buffered(concurrency.get())
        .try_collect()
        .await?;
    let mut output = vec![None; ranges.len()];
    for (group, bytes) in &fetched {
        fill_group(&mut output, ranges, group, bytes)?;
    }
    filled(output)
}

fn group_length(group: &CoalescedRange) -> FileResult<usize> {
    usize::try_from(group.range.end - group.range.start).map_err(|_| {
        FileError::new(
            FileErrorKind::ResourceExhausted,
            "decoder input range is too large",
        )
    })
}

/// A group serving exactly one decoder range may fill the exact-range cache;
/// a merged backing must not.
fn is_exact(group: &CoalescedRange, ranges: &[Range<u64>]) -> bool {
    group.requests.len() == 1 && ranges[group.requests[0]] == group.range
}

fn fill_group(
    output: &mut [Option<Bytes>],
    ranges: &[Range<u64>],
    group: &CoalescedRange,
    bytes: &Bytes,
) -> FileResult<()> {
    for index in &group.requests {
        let range = &ranges[*index];
        let start = usize::try_from(range.start - group.range.start).map_err(|_| {
            FileError::new(
                FileErrorKind::ResourceExhausted,
                "decoder input slice is too large",
            )
        })?;
        let end = usize::try_from(range.end - group.range.start).map_err(|_| {
            FileError::new(
                FileErrorKind::ResourceExhausted,
                "decoder input slice is too large",
            )
        })?;
        output[*index] = Some(bytes.slice(start..end));
    }
    Ok(())
}

fn filled(output: Vec<Option<Bytes>>) -> FileResult<Vec<Bytes>> {
    output
        .into_iter()
        .map(|bytes| {
            bytes.ok_or_else(|| {
                FileError::new(
                    FileErrorKind::Internal,
                    "decoder input range was not filled",
                )
            })
        })
        .collect()
}

#[cfg(test)]
mod tests;
