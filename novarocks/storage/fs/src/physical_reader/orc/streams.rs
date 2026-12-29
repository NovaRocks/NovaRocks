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

//! Adapt the SDK's sequence of per-stream calls to one range plan per stripe.
use std::{
    io::{self, Read},
    ops::Range,
};

use bytes::Bytes;
use futures::future::BoxFuture;
use orc_rust::{
    compression::Decompressor,
    proto::{StripeFooter, column_encoding::Kind as Encoding, stream, r#type::Kind},
    reader::AsyncChunkReader,
    schema::RootDataType,
    stripe::Stripe,
};
use prost::Message;

use super::super::range_io::read_decoder_ranges_async;
use super::{OrcFooterRead, OrcStripe, corrupt, input::file_error};
use crate::{FileError, FileErrorKind, FileResult};

pub(super) async fn open(
    file: &OrcFooterRead,
    roots: &RootDataType,
    stripe: &OrcStripe,
) -> FileResult<Stripe> {
    let info = file
        .metadata
        .stripe_metadatas()
        .get(stripe.ordinal)
        .ok_or_else(|| corrupt("missing ORC stripe metadata"))?;
    let mut input = StripeInput {
        file,
        roots,
        stripe,
        streams: None,
    };
    Stripe::new_async(&mut input, &file.metadata, roots, info)
        .await
        .map_err(file_error)
}

type Streams = std::iter::Zip<std::vec::IntoIter<Range<u64>>, std::vec::IntoIter<Bytes>>;

struct StripeInput<'a> {
    file: &'a OrcFooterRead,
    roots: &'a RootDataType,
    stripe: &'a OrcStripe,
    streams: Option<Streams>,
}

impl StripeInput<'_> {
    async fn read(&mut self, offset: u64, length: u64) -> FileResult<Bytes> {
        let file = self.file;
        file.request.context.check_active()?;
        if let Some(streams) = &mut self.streams {
            if length == 0 {
                return Ok(Bytes::new());
            }
            return streams
                .next()
                .filter(|(r, _)| r.start == offset && r.end - r.start == length)
                .map(|(_, data)| data)
                .ok_or_else(|| corrupt("unexpected ORC stream range"));
        }

        // Stripe::new_async asks for the footer first. Inspect its original wire
        // numbers before the generated accessors can substitute enum defaults.
        let length = usize::try_from(length).map_err(|_| corrupt("ORC stripe footer too large"))?;
        let bytes = file.reader.read_bytes_async(offset, length).await?;
        file.request.context.cooperate().await?;
        let ranges = self.ranges(bytes.clone(), offset)?;
        let data = read_decoder_ranges_async(&file.reader, &ranges, file.request.options).await?;
        file.request.context.check_active()?;
        self.streams = Some(ranges.into_iter().zip(data));
        Ok(bytes)
    }

    fn ranges(&self, bytes: Bytes, footer_start: u64) -> FileResult<Vec<Range<u64>>> {
        let message = if let Some(codec) = self.file.metadata.compression() {
            let mut output = Vec::new();
            Decompressor::new(bytes, Some(codec), Vec::new())
                .read_to_end(&mut output)
                .map_err(|e| {
                    FileError::with_source(
                        FileErrorKind::Corrupt,
                        "invalid compressed ORC stripe footer",
                        e,
                    )
                })?;
            Bytes::from(output)
        } else {
            bytes
        };
        let footer = StripeFooter::decode(message).map_err(|e| {
            FileError::with_source(FileErrorKind::Corrupt, "invalid ORC stripe footer", e)
        })?;
        // The upstream reader unconditionally unwraps a present zone.
        let writer_zone = footer
            .writer_timezone
            .as_deref()
            .map(|zone| {
                zone.parse::<chrono_tz::Tz>().map_err(|_| {
                    FileError::unsupported(format!("unsupported ORC writer time zone {zone:?}"))
                })
            })
            .transpose()?;
        for (id, ty) in self.file.facts.types.iter().enumerate().skip(1) {
            if !self.roots.contains_column_index(id) {
                continue;
            }
            // The SDK converts local timestamps before exposing their value.
            // Non-UTC conversion loses the sign at the epoch and can overflow
            // chrono's date range. INSTANT always uses the UTC decoder.
            if ty.kind == Kind::Timestamp as i32
                && writer_zone.is_some_and(|zone| zone != chrono_tz::UTC)
            {
                return Err(FileError::unsupported(format!(
                    "ORC TIMESTAMP column {id} needs a UTC writer time zone"
                )));
            }
            let column = footer
                .columns
                .get(id)
                .ok_or_else(|| corrupt("missing ORC column encoding"))?;
            let encoding = Encoding::try_from(column.kind.unwrap_or(Encoding::Direct as i32))
                .map_err(|_| {
                    FileError::unsupported(format!("unknown ORC encoding for column {id}"))
                })?;
            if ty.kind == Kind::Binary as i32
                && !matches!(encoding, Encoding::Direct | Encoding::DirectV2)
            {
                return Err(FileError::new(
                    FileErrorKind::Corrupt,
                    format!(
                        "ORC BINARY column {id} has incompatible encoding {}",
                        encoding.as_str_name()
                    ),
                ));
            }
        }
        let mut position = self.stripe.offset;
        let mut ranges = Vec::new();
        for descriptor in footer.streams {
            let start = position;
            position = start
                .checked_add(descriptor.length())
                .filter(|end| *end <= footer_start)
                .ok_or_else(|| corrupt("ORC stream exceeds stripe data"))?;
            if self
                .roots
                .contains_column_index(descriptor.column() as usize)
            {
                if let Some(kind) = descriptor.kind {
                    stream::Kind::try_from(kind).map_err(|_| {
                        FileError::unsupported(format!(
                            "unknown ORC stream kind {kind} for column {}",
                            descriptor.column()
                        ))
                    })?;
                }
                if start != position {
                    ranges.push(start..position);
                }
            }
        }
        Ok(ranges)
    }
}

impl AsyncChunkReader for StripeInput<'_> {
    fn len(&mut self) -> BoxFuture<'_, io::Result<u64>> {
        Box::pin(async { Ok(self.file.file_size()) })
    }
    fn get_bytes(&mut self, offset: u64, length: u64) -> BoxFuture<'_, io::Result<Bytes>> {
        Box::pin(async move { self.read(offset, length).await.map_err(io::Error::other) })
    }
}
