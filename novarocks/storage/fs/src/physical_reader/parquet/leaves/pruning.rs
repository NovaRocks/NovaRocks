// SPDX-License-Identifier: Apache-2.0

use super::super::leaf_facts::{StoredValue, endpoint};
use super::*;
use novarocks_connector_types::ConnectorValue;
use parquet::basic::Encoding;
use parquet::bloom_filter::{Sbbf, SbbfPushDecoder};
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::ColumnChunkMetaData;

pub(super) async fn possible(
    open: &ReaderOpen,
    request: &FileReadRequest,
    options: ParquetLeafOptions,
    metadata: &ParquetMetaData,
    ordinal: usize,
) -> FileResult<bool> {
    let group = metadata.row_group(ordinal);
    for predicate in request.predicates.iter() {
        let column = group.column(predicate.leaf());
        let domain = predicate.domain();
        if column.column_descr().max_rep_level() != 0
            || domain.values().is_none()
            || domain.values().is_all()
            || (domain.null_allowed()
                && column.column_descr().max_def_level() != 0
                && column.statistics().and_then(Statistics::null_count_opt) != Some(0))
        {
            continue;
        }
        let translation = LeafTranslation::new(metadata, predicate)?;
        if !translation.comparable()
            || translation
                .row_group(group, predicate.leaf())?
                .judge(predicate)?
                .covers
        {
            continue;
        }
        if options.use_bloom_filter
            && column.bloom_filter_offset().is_some()
            && let Some(values) = domain.values().discrete_values()
            && let Some(filter) = bloom(&open.chunk_reader, column).await?
            && !values
                .iter()
                .any(|v| matches_bloom(&filter, column.column_type(), v))
        {
            return Ok(false);
        }
        if let Some(offset) = column.dictionary_page_offset()
            && column.page_encoding_stats_mask().is_some_and(|mask| {
                mask.is_only(Encoding::RLE_DICTIONARY) || mask.is_only(Encoding::PLAIN_DICTIONARY)
            })
        {
            let length = usize::try_from(column.data_page_offset() - offset)
                .map_err(|_| corrupt("Invalid Parquet dictionary offset"))?;
            let bytes = open
                .chunk_reader
                .read_bytes_async(offset as u64, length)
                .await?;
            let input = input::Input {
                size: open.chunk_reader.file_size(),
                spans: vec![(offset as u64, bytes)],
                limit: options.max_page_read_size,
                indexed: false,
            };
            let mut reader = SerializedPageReader::new(
                Arc::new(input),
                column,
                row_count(metadata, ordinal)?,
                None,
            )
            .map_err(|e| parquet_error("open Parquet dictionary", e))?;
            let page = reader
                .get_next_page()
                .map_err(|e| parquet_error("decode Parquet dictionary", e))?;
            let Some(Page::DictionaryPage {
                buf,
                num_values,
                encoding,
                ..
            }) = page
            else {
                return Err(corrupt("Missing Parquet dictionary"));
            };
            if matches!(encoding, Encoding::PLAIN | Encoding::PLAIN_DICTIONARY)
                && !dictionary_matches(predicate, column.column_type(), &buf, num_values)?
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

async fn bloom(
    reader: &BoundChunkReader,
    column: &ColumnChunkMetaData,
) -> FileResult<Option<Sbbf>> {
    let error = |e| parquet_error("decode Parquet Bloom filter", e);
    let Some(mut decoder) = SbbfPushDecoder::try_new(column).map_err(error)? else {
        return Ok(None);
    };
    loop {
        match decoder.try_decode().map_err(error)? {
            DecodeResult::NeedsData(ranges) => {
                for range in ranges {
                    let length = usize::try_from(range.end - range.start)
                        .map_err(|_| corrupt("Parquet Bloom filter length overflow"))?;
                    let bytes = reader.read_bytes_async(range.start, length).await?;
                    decoder.push_range(range, bytes).map_err(error)?;
                }
            }
            DecodeResult::Data(filter) => return Ok(Some(filter)),
            DecodeResult::Finished => return Err(corrupt("Missing Parquet Bloom filter")),
        }
    }
}

fn matches_bloom(filter: &Sbbf, physical: ParquetType, value: &ConnectorValue) -> bool {
    use ConnectorValue as V;
    match value {
        V::TinyInt(n) => filter.check(&i32::from(*n)),
        V::SmallInt(n) => filter.check(&i32::from(*n)),
        V::Integer(n) | V::Date(n) => filter.check(n),
        V::BigInt(n) if physical == ParquetType::INT32 => {
            i32::try_from(*n).is_ok_and(|n| filter.check(&n))
        }
        V::BigInt(n) => filter.check(n),
        V::Varchar(s) => filter.check(s.as_ref()),
        _ => true,
    }
}

// PLAIN dictionary entries have no definition levels. Reuse the same exact
// conversion as statistics and retain the group if an entry cannot compare.
fn dictionary_matches(
    predicate: &ParquetLeafPredicate,
    physical: ParquetType,
    mut bytes: &[u8],
    count: u32,
) -> FileResult<bool> {
    let domain = predicate.domain();
    for _ in 0..count {
        let invalid = || corrupt("Truncated Parquet dictionary");
        let stored = match physical {
            ParquetType::INT32 => StoredValue::Int32(i32::from_le_bytes(
                bytes
                    .split_off(..4)
                    .ok_or_else(invalid)?
                    .try_into()
                    .expect("fixed width"),
            )),
            ParquetType::INT64 => StoredValue::Int64(i64::from_le_bytes(
                bytes
                    .split_off(..8)
                    .ok_or_else(invalid)?
                    .try_into()
                    .expect("fixed width"),
            )),
            ParquetType::BYTE_ARRAY => {
                let n = u32::from_le_bytes(
                    bytes
                        .split_off(..4)
                        .ok_or_else(invalid)?
                        .try_into()
                        .expect("fixed width"),
                ) as usize;
                StoredValue::Bytes(bytes.split_off(..n).ok_or_else(invalid)?)
            }
            _ => return Ok(true),
        };
        let Some(value) = endpoint(stored, domain.value_type()) else {
            return Ok(true);
        };
        if domain.overlaps_bounds(false, true, Some(value), Some(value))? {
            return Ok(true);
        }
    }
    Ok(false)
}
