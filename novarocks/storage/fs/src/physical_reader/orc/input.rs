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

use std::io::{self, Read};

use bytes::{Bytes, BytesMut};
use futures::future::BoxFuture;
use orc_rust::{
    compression::{Compression, Decompressor},
    error::OrcError,
    proto::{CompressionKind, Footer, Metadata, PostScript},
    reader::AsyncChunkReader,
};
use prost::Message;

use super::{BoundChunkReader, OrcFileFacts, corrupt, footer, statistics::Retained};
use crate::{FileError, FileErrorKind, FileReadContext, FileResult};

/// Intercept the SDK's suffix and optional prefix read. Never reopen the object.
pub(super) struct TailReader<'a> {
    reader: BoundChunkReader,
    context: &'a FileReadContext,
    tail: Option<Tail>,
    retain_statistics: bool,
    plain: Option<(OrcFileFacts, Option<Retained>)>,
}

struct Tail {
    postscript: PostScript,
    start: u64,
    missing: usize,
    footer_length: usize,
    // Metadata + Footer bytes seen so far, excluding PostScript and probe overlap.
    bytes: Bytes,
}

impl Tail {
    fn parse(bytes: &Bytes, file_size: u64) -> FileResult<Self> {
        let (&length, body) = bytes
            .split_last()
            .ok_or_else(|| corrupt("empty ORC tail"))?;
        let end = body
            .len()
            .checked_sub(usize::from(length))
            .ok_or_else(|| corrupt("truncated ORC postscript"))?;
        let ps = PostScript::decode(&body[end..]).map_err(decode_error)?;
        if let Some(raw) = ps.compression {
            CompressionKind::try_from(raw)
                .map_err(|_| FileError::unsupported("unknown ORC compression"))?;
        }
        if ps.magic.as_deref().is_some_and(|magic| magic != "ORC") {
            return Err(corrupt("invalid ORC postscript magic"));
        }
        if ps.stripe_statistics_length() != 0 {
            return Err(FileError::unsupported("encrypted ORC stripe statistics"));
        }
        let footer = ps
            .footer_length
            .ok_or_else(|| corrupt("missing ORC footer length"))?;
        let metadata = ps
            .metadata_length
            .ok_or_else(|| corrupt("missing ORC metadata length"))?;
        let size = footer
            .checked_add(metadata)
            .ok_or_else(|| corrupt("ORC tail length overflow"))?;
        let start = file_size
            .checked_sub(1 + u64::from(length))
            .and_then(|v| v.checked_sub(size))
            .filter(|v| *v >= 3)
            .ok_or_else(|| corrupt("ORC tail exceeds file length"))?;
        let size = usize::try_from(size).map_err(|_| corrupt("ORC tail too large for platform"))?;
        let footer_length =
            usize::try_from(footer).map_err(|_| corrupt("ORC footer too large for platform"))?;
        Ok(Self {
            postscript: ps,
            start,
            footer_length,
            missing: size.saturating_sub(end),
            bytes: bytes.slice(end.saturating_sub(size)..end),
        })
    }

    fn prepend(&mut self, start: u64, prefix: &Bytes) -> FileResult<()> {
        if start != self.start || prefix.len() != self.missing {
            return Err(corrupt("unexpected ORC tail range"));
        }
        let mut bytes = BytesMut::with_capacity(self.missing + self.bytes.len());
        bytes.extend_from_slice(prefix);
        bytes.extend_from_slice(&self.bytes);
        self.bytes = bytes.freeze();
        self.missing = 0;
        Ok(())
    }

    fn decode(
        self,
        compression: Option<Compression>,
        retain_statistics: bool,
    ) -> FileResult<(OrcFileFacts, Option<Retained>)> {
        let at = self
            .bytes
            .len()
            .checked_sub(self.footer_length)
            .ok_or_else(|| corrupt("incomplete ORC footer"))?;
        let body = self.bytes.slice(at..);
        let (footer, statistics) = match compression {
            None => {
                let footer = Footer::decode(body).map_err(decode_error)?;
                footer::check_buckets(&footer.statistics)?;
                let metadata = Metadata::decode(self.bytes.slice(..at)).map_err(decode_error)?;
                for stripe in &metadata.stripe_stats {
                    footer::check_buckets(&stripe.col_stats)?;
                }
                (
                    footer,
                    retain_statistics.then_some(Retained::Plain(metadata)),
                )
            }
            Some(codec) => {
                let mut decoded = Vec::new();
                Decompressor::new(body, Some(codec), Vec::new())
                    .read_to_end(&mut decoded)
                    .map_err(|err| {
                        FileError::with_source(
                            FileErrorKind::Corrupt,
                            "invalid ORC compressed footer",
                            err,
                        )
                    })?;
                // Keep only Metadata. A slice could pin the entire tail probe
                // or even a much larger shared input during connector binding.
                let statistics = (retain_statistics && at != 0).then(|| {
                    Retained::Compressed(Bytes::copy_from_slice(&self.bytes[..at]), codec)
                });
                (
                    Footer::decode(decoded.as_slice()).map_err(decode_error)?,
                    statistics,
                )
            }
        };
        Ok((
            footer::facts(footer, self.postscript, self.start)?,
            statistics,
        ))
    }
}

impl<'a> TailReader<'a> {
    pub(super) fn new(
        reader: BoundChunkReader,
        context: &'a FileReadContext,
        retain_statistics: bool,
    ) -> Self {
        Self {
            reader,
            context,
            tail: None,
            plain: None,
            retain_statistics,
        }
    }

    async fn read(&mut self, offset: u64, length: u64) -> FileResult<Bytes> {
        self.context.check_active()?;
        let length = usize::try_from(length).map_err(|_| corrupt("ORC range length overflow"))?;
        let bytes = self.reader.read_bytes_async(offset, length).await?;
        self.context.check_active()?;
        if bytes.len() != length {
            return Err(corrupt("short ORC tail read"));
        }
        let tail = match self.tail.take() {
            Some(mut tail) => {
                tail.prepend(offset, &bytes)?;
                tail
            }
            None => Tail::parse(&bytes, self.reader.file_size())?,
        };
        if tail.missing == 0 && tail.postscript.compression() == CompressionKind::None {
            // Guard the SDK's unchecked boolean bucket access before passing it the bytes.
            self.plain = Some(tail.decode(None, self.retain_statistics)?);
        } else {
            self.tail = Some(tail);
        }
        Ok(bytes)
    }

    pub(super) fn finish(
        self,
        compression: Option<Compression>,
    ) -> FileResult<(OrcFileFacts, Option<Retained>)> {
        if let Some(facts) = self.plain {
            return Ok(facts);
        }
        self.tail
            .ok_or_else(|| corrupt("missing ORC file tail"))?
            .decode(compression, self.retain_statistics)
    }
}

impl AsyncChunkReader for TailReader<'_> {
    fn len(&mut self) -> BoxFuture<'_, io::Result<u64>> {
        Box::pin(async { Ok(self.reader.file_size()) })
    }

    fn get_bytes(&mut self, offset: u64, length: u64) -> BoxFuture<'_, io::Result<Bytes>> {
        Box::pin(async move { self.read(offset, length).await.map_err(io::Error::other) })
    }
}

fn decode_error(error: prost::DecodeError) -> FileError {
    FileError::with_source(FileErrorKind::Corrupt, "invalid ORC tail message", error)
}

pub(super) fn file_error(error: OrcError) -> FileError {
    match error {
        OrcError::IoError { source, .. } => match source.downcast::<FileError>() {
            Ok(original) => original,
            Err(other) => {
                FileError::with_source(FileErrorKind::Corrupt, "invalid ORC compressed data", other)
            }
        },
        other => FileError::with_source(FileErrorKind::Corrupt, "invalid ORC file metadata", other),
    }
}
