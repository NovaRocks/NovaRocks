// SPDX-License-Identifier: Apache-2.0

//! Preserve file offsets for the upstream page reader, including gaps it
//! skips without fetching. A sequential chunk has one contiguous span.
use super::*;
use bytes::Bytes;
use parquet::errors::{ParquetError, Result as PResult};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::reader::{ChunkReader, Length};
use std::io::{self, Cursor, Read};
use thrift::protocol::{TCompactInputProtocol, TInputProtocol, TType};

pub(super) struct Input {
    pub size: u64,
    pub spans: Vec<(u64, Bytes)>,
    pub limit: u64,
    pub indexed: bool,
}
impl Length for Input {
    fn len(&self) -> u64 {
        self.size
    }
}

fn invalid(message: &str) -> ParquetError {
    ParquetError::General(message.into())
}

// The upstream PageReader returns decompressed pages. Check field 2 of
// PageHeader at the last boundary *before* its decompressor allocates.
fn page_size(data: &[u8]) -> thrift::Result<Option<i32>> {
    let mut input = TCompactInputProtocol::new(data);
    input.read_struct_begin()?;
    loop {
        let field = input.read_field_begin()?;
        if field.field_type == TType::Stop {
            return Ok(None);
        }
        if field.id == Some(2) && field.field_type == TType::I32 {
            return input.read_i32().map(Some);
        }
        input.skip(field.field_type)?;
        input.read_field_end()?;
    }
}

impl Input {
    fn bytes_at(&self, start: u64) -> PResult<Bytes> {
        let i = self.spans.partition_point(|(offset, _)| *offset <= start);
        let Some((offset, bytes)) = self.spans[..i].last() else {
            return Err(invalid("Missing Parquet page"));
        };
        let skip = usize::try_from(start - offset)?;
        if skip > bytes.len() {
            return Err(invalid("Parquet page offset outside chunk"));
        }
        Ok(bytes.slice(skip..))
    }
    fn check(bytes: &[u8], limit: u64) -> PResult<()> {
        let size = page_size(bytes)
            .ok()
            .flatten()
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(|| invalid("Invalid Parquet page size"))?;
        if size > limit {
            return Err(invalid("Parquet page exceeds parquet.max-page-read-size"));
        }
        Ok(())
    }
}
// After peek_next_page, the sequential reader opens another cursor at
// the payload but uses its buffered header without reading that cursor.
// Inspect only the cursor that actually supplies the header.
pub(super) struct Header {
    cursor: Cursor<Bytes>,
    limit: u64,
}
impl Read for Header {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.cursor.position() == 0 && !out.is_empty() {
            Input::check(self.cursor.get_ref(), self.limit)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        }
        self.cursor.read(out)
    }
}
impl ChunkReader for Input {
    type T = Header;
    fn get_read(&self, start: u64) -> PResult<Self::T> {
        let bytes = self.bytes_at(start)?;
        Ok(Header {
            cursor: Cursor::new(bytes),
            limit: self.limit,
        })
    }
    fn get_bytes(&self, start: u64, len: usize) -> PResult<Bytes> {
        let bytes = self.bytes_at(start)?;
        if len > bytes.len() {
            return Err(invalid("Truncated Parquet page"));
        }
        let bytes = bytes.slice(..len);
        // With an offset index this buffer includes the header. Without
        // one, get_read already checked it and these are just payload bytes.
        if self.indexed {
            Self::check(&bytes, self.limit)?;
        }
        Ok(bytes)
    }
}

struct Chunk {
    ranges: Range<usize>,
    locations: Option<Vec<PageLocation>>,
}

impl Group {
    fn plan(
        &self,
        metadata: &ParquetMetaData,
        leaf: usize,
        ranges: &mut Vec<Range<u64>>,
    ) -> FileResult<Chunk> {
        let column = metadata.row_group(self.ordinal).column(leaf);
        let (start, len) = column.byte_range();
        let end = start
            .checked_add(len)
            .ok_or_else(|| corrupt("Parquet chunk range overflow"))?;
        let begin = ranges.len();
        let pages = metadata
            .page_index()
            .and_then(|index| index.offset_index(self.ordinal, leaf))
            .filter(|_| self.partial && column.column_descr().max_rep_level() == 0)
            .map(|offsets| offsets.page_locations());
        if let Some(pages) = pages {
            let data = column.data_page_offset() as u64;
            if pages.first().map(|p| p.offset) != Some(data as i64)
                || data < start
                || data - start > i32::MAX as u64
            {
                return Err(corrupt("Invalid Parquet first page offset"));
            }
            if start < data {
                ranges.push(start..data);
            }
            let mut previous = data;
            let mut kept = self.kept.iter().peekable();
            for (index, page) in pages.iter().enumerate() {
                let offset = page.offset as u64;
                if offset < previous
                    || offset >= end
                    || page.compressed_page_size <= 0
                    || page.compressed_page_size as u64 > end - offset
                {
                    return Err(corrupt("Invalid Parquet page location"));
                }
                previous = offset + page.compressed_page_size as u64;
                let first = page.first_row_index as usize;
                let after = pages
                    .get(index + 1)
                    .map_or(self.rows, |p| p.first_row_index as usize);
                while kept.peek().is_some_and(|r| r.end <= first) {
                    kept.next();
                }
                if kept.peek().is_some_and(|r| r.start < after) {
                    ranges.push(offset..previous);
                }
            }
        } else {
            ranges.push(start..end);
        }
        Ok(Chunk {
            ranges: begin..ranges.len(),
            locations: pages.map(|p| p.to_vec()),
        })
    }
}

pub(super) struct Plan {
    ranges: Vec<Range<u64>>,
    chunks: Vec<Chunk>,
    bytes: u64,
}

impl ParquetLeafReader {
    /// Include the gaps retained by merged Bytes, and omit pages that
    /// will never be fetched. Keep the plan until this group finishes.
    pub fn next_group_bytes(&mut self) -> FileResult<u64> {
        if self.groups.is_empty() {
            return Ok(0);
        }
        if let Some(plan) = &self.plan {
            return Ok(plan.bytes);
        }

        let group = &self.groups[0];
        let mut ranges = Vec::new();
        let chunks = self
            .leaves
            .iter()
            .map(|&leaf| group.plan(&self.metadata, leaf, &mut ranges))
            .collect::<FileResult<Vec<_>>>()?;
        let bytes = coalesce_ranges(&ranges, self.open.chunk_reader.file_size(), self.options)?
            .iter()
            .fold(0u64, |n, r| n.saturating_add(r.range.end - r.range.start));
        self.plan = Some(Plan {
            ranges,
            chunks,
            bytes,
        });
        Ok(bytes)
    }

    pub(super) async fn load_group(&mut self) -> FileResult<()> {
        self.next_group_bytes()?;
        let group = &self.groups[0];
        let plan = self.plan.as_mut().expect("planned group");
        let ranges = &plan.ranges;
        let chunks = std::mem::take(&mut plan.chunks);
        let data = read_decoder_ranges_async(&self.open.chunk_reader, ranges, self.options).await?;
        for (&leaf, chunk) in self.leaves.iter().zip(chunks) {
            self.context.check_active()?;
            let input = Input {
                size: self.open.chunk_reader.file_size(),
                spans: chunk
                    .ranges
                    .map(|index| (ranges[index].start, data[index].clone()))
                    .collect(),
                limit: self.max_page_read_size,
                indexed: chunk.locations.is_some(),
            };
            let column = self.metadata.row_group(group.ordinal).column(leaf);
            let pages =
                SerializedPageReader::new(Arc::new(input), column, group.rows, chunk.locations)
                    .map_err(|e| parquet_error("open Parquet pages", e))?;
            self.columns.push(get_column_reader(
                column.column_descr_ptr(),
                Box::new(pages),
            ));
        }
        Ok(())
    }
}
