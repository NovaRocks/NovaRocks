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

use orc_rust::proto::{self, r#type::Kind};

use super::{OrcFileFacts, OrcStripe, OrcType, corrupt};
use crate::{FileError, FileResult};

pub(super) fn facts(
    footer: proto::Footer,
    postscript: proto::PostScript,
    tail_start: u64,
) -> FileResult<OrcFileFacts> {
    if footer.encryption.is_some() {
        return Err(FileError::unsupported("encrypted ORC footer"));
    }
    let types = footer
        .types
        .into_iter()
        .enumerate()
        .map(|(id, ty)| column(id, ty))
        .collect::<FileResult<Vec<_>>>()?;
    if types.is_empty() {
        return Err(corrupt("missing ORC root type"));
    }
    let stripes = directory(
        footer.stripes,
        footer.header_length.unwrap_or(3),
        tail_start,
        footer
            .number_of_rows
            .ok_or_else(|| corrupt("missing ORC file row count"))?,
    )?;
    Ok(OrcFileFacts {
        types,
        stripes,
        version: postscript.version,
        compression: postscript.compression,
        compression_block_size: postscript.compression_block_size,
        writer: footer.writer,
        writer_version: postscript.writer_version,
        software_version: footer.software_version,
        calendar: footer.calendar,
    })
}

fn column(id: usize, ty: proto::Type) -> FileResult<OrcType> {
    let kind = ty.kind.ok_or_else(|| corrupt("missing ORC type kind"))?;
    // The SDK asserts a struct root and recursively follows child IDs.
    // An unknown leaf can still be described without decoding its values.
    if id == 0 && kind != Kind::Struct as i32 {
        return Err(FileError::unsupported("ORC requires a STRUCT root"));
    }
    if Kind::try_from(kind).is_err() && !ty.subtypes.is_empty() {
        return Err(FileError::unsupported("unknown ORC container kind"));
    }
    if ty.subtypes.iter().any(|&child| child as usize <= id) {
        return Err(corrupt("invalid ORC child type reference"));
    }
    Ok(OrcType {
        kind,
        subtypes: ty.subtypes,
        field_names: ty.field_names,
        maximum_length: ty.maximum_length,
        precision: ty.precision,
        scale: ty.scale,
        attributes: ty
            .attributes
            .into_iter()
            .map(|pair| (pair.key, pair.value))
            .collect(),
    })
}

fn directory(
    entries: Vec<proto::StripeInformation>,
    header_end: u64,
    tail_start: u64,
    file_rows: u64,
) -> FileResult<Vec<OrcStripe>> {
    let mut stripes = Vec::with_capacity(entries.len());
    for (ordinal, entry) in entries.into_iter().enumerate() {
        let offset = entry
            .offset
            .ok_or_else(|| corrupt("missing ORC stripe offset"))?;
        let row_count = entry
            .number_of_rows
            .filter(|n| *n > 0)
            .ok_or_else(|| corrupt("missing or empty ORC stripe row count"))?;
        let footer_length = entry
            .footer_length
            .filter(|n| *n > 0)
            .ok_or_else(|| corrupt("missing or empty ORC stripe footer"))?;
        stripes.push(OrcStripe {
            ordinal,
            offset,
            row_count,
            footer_length,
            index_length: entry.index_length(),
            data_length: entry.data_length(),
            first_row: 0,
        });
    }
    stripes.sort_unstable_by_key(|entry| entry.offset);
    let mut next_row = 0u64;
    let mut end = header_end;
    for stripe in &mut stripes {
        if stripe.offset < end {
            return Err(corrupt("overlapping ORC stripe or header"));
        }
        end = stripe
            .offset
            .checked_add(stripe.index_length)
            .and_then(|v| v.checked_add(stripe.data_length))
            .and_then(|v| v.checked_add(stripe.footer_length))
            .filter(|v| *v <= tail_start)
            .ok_or_else(|| corrupt("ORC stripe outside data region"))?;
        stripe.first_row = next_row;
        next_row = next_row
            .checked_add(stripe.row_count)
            .ok_or_else(|| corrupt("ORC stripe row count overflow"))?;
    }
    if file_rows != next_row {
        return Err(corrupt("ORC stripe row total differs from file row count"));
    }
    Ok(stripes)
}

pub(super) fn check_buckets(stats: &[proto::ColumnStatistics]) -> FileResult<()> {
    for field in stats {
        if field.number_of_values() > 0
            && field
                .bucket_statistics
                .as_ref()
                .is_some_and(|b| b.count.is_empty())
        {
            return Err(FileError::unsupported(
                "empty ORC boolean bucket with nonzero count",
            ));
        }
    }
    Ok(())
}
