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

//! Pin a live, immutable local reference without keeping its descriptor.
//! Each source segment validates the descriptor that supplies its bytes.

use std::os::unix::fs::MetadataExt;
use std::path::Path;

use bytes::Bytes;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use super::{BoundFile, IncompleteRead, map_local_install_error, normalize_bound_relative_path};
use crate::{FileCancellation, FileError, FileErrorKind, FileReadRange, FileResult};

#[derive(Clone, Eq, Hash, PartialEq)]
pub(super) struct LocalGeneration {
    device: u64,
    inode: u64,
    length: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl BoundFile {
    async fn open_local_source(&self) -> FileResult<File> {
        let info = self.access.operator.info();
        if info.scheme() != "fs" {
            return Err(FileError::invalid(
                "local generation requires a filesystem operator",
            ));
        }
        let relative = normalize_bound_relative_path(
            Path::new(self.operator_relative_path()),
            self.location().original(),
        )?;
        // Reuse the operator's canonical root even if a symlink in the
        // original catalog location has since been retargeted.
        tokio::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(Path::new(&info.root()).join(relative))
            .await
            .map_err(|error| map_local_install_error("open bound local file", error))
    }

    pub(super) async fn local_generation(
        &self,
        cancellation: &FileCancellation,
    ) -> FileResult<Option<LocalGeneration>> {
        if self.access.operator.info().scheme() != "fs" {
            return Ok(None);
        }
        let observe = async {
            let file = self.open_local_source().await?;
            LocalGeneration::observe(&file).await
        };
        let version = tokio::select! {
            result = observe => result?,
            error = cancellation.ended() => return Err(error),
        };
        cancellation.check()?;
        if let Some(version) = &version
            && version.length != self.identity.file_size()
        {
            return Err(FileError::new(
                FileErrorKind::Corrupt,
                "local length differs from bound file",
            ));
        }
        Ok(version)
    }

    pub(super) async fn read_local_bytes(
        &self,
        range: FileReadRange,
        cancellation: &FileCancellation,
    ) -> FileResult<Bytes> {
        let length = match range {
            FileReadRange::WholeFile => self.identity.file_size(),
            FileReadRange::Bounded { offset, length } => {
                if offset
                    .checked_add(length)
                    .is_none_or(|end| end > self.identity.file_size())
                {
                    return Err(FileError::new(
                        FileErrorKind::Corrupt,
                        "local range exceeds bound file length",
                    ));
                }
                length
            }
        };
        let length = usize::try_from(length)
            .map_err(|_| FileError::invalid("local read exceeds address space"))?;
        let mut target = Vec::new();
        target.try_reserve_exact(length).map_err(|_| {
            FileError::new(
                FileErrorKind::ResourceExhausted,
                "could not allocate local read target",
            )
        })?;
        target.resize(length, 0);
        self.read_source_into(range, &mut target, cancellation)
            .await?;
        Ok(Bytes::from(target))
    }
}

impl LocalGeneration {
    pub(super) fn update_digest(&self, hash: &mut sha2::Sha256) {
        use sha2::Digest;

        hash.update(self.device.to_le_bytes());
        hash.update(self.inode.to_le_bytes());
        hash.update(self.length.to_le_bytes());
        for (seconds, nanos) in [self.modified, self.changed] {
            hash.update(seconds.to_le_bytes());
            hash.update(nanos.to_le_bytes());
        }
    }

    async fn observe(file: &File) -> FileResult<Option<Self>> {
        let metadata = file
            .metadata()
            .await
            .map_err(|error| map_local_install_error("observe local file generation", error))?;
        Ok(metadata.is_file().then(|| Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            length: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        }))
    }

    async fn check(&self, file: &File) -> FileResult<()> {
        if Self::observe(file).await?.as_ref() != Some(self) {
            return Err(FileError::new(
                FileErrorKind::Conflict,
                "bound local file generation changed",
            ));
        }
        Ok(())
    }

    pub(super) async fn stat(
        &self,
        source: &BoundFile,
        cancellation: &FileCancellation,
    ) -> FileResult<opendal::Metadata> {
        tokio::select! {
            result = async { self.check(&source.open_local_source().await?).await } => result?,
            error = cancellation.ended() => return Err(error),
        }
        cancellation.check()?;
        let mut result = opendal::MetadataBuilder::file(self.length);
        let (seconds, nanos) = self.modified;
        let timestamp = opendal::raw::Timestamp::new(seconds, nanos as i32).map_err(|_| {
            FileError::new(
                FileErrorKind::Invalid,
                "Local file timestamp is out of range",
            )
        })?;
        result.last_modified(timestamp);
        Ok(result.build())
    }

    pub(super) async fn read_into(
        &self,
        source: &BoundFile,
        offset: u64,
        expected: usize,
        target: super::ReadTarget<'_>,
        cancellation: &FileCancellation,
    ) -> FileResult<()> {
        let read =
            async {
                let mut file = source.open_local_source().await?;
                self.check(&file).await?;
                if offset != 0 {
                    file.seek(std::io::SeekFrom::Start(offset))
                        .await
                        .map_err(|error| map_local_install_error("seek bound local file", error))?;
                }
                let mut partial = IncompleteRead {
                    observed: 0,
                    file: source,
                };
                match target {
                    super::ReadTarget::Direct(target) => {
                        while partial.observed < target.len() {
                            let read = file.read(&mut target[partial.observed..]).await.map_err(
                                |error| map_local_install_error("read bound local file", error),
                            )?;
                            if read == 0 {
                                return Err(FileError::new(
                                    FileErrorKind::Corrupt,
                                    "bound local file ended early",
                                ));
                            }
                            partial.observed += read;
                        }
                    }
                    super::ReadTarget::Stream(consume) => {
                        use tokio::io::AsyncBufReadExt;
                        let mut stream = tokio::io::BufReader::new(file.take(expected as u64));
                        while partial.observed < expected {
                            let chunk = stream.fill_buf().await.map_err(|error| {
                                map_local_install_error("read bound local file", error)
                            })?;
                            if chunk.is_empty() {
                                return Err(FileError::new(
                                    FileErrorKind::Corrupt,
                                    "bound local file ended early",
                                ));
                            }
                            let length = chunk.len();
                            consume(offset + partial.observed as u64, chunk);
                            partial.observed += length;
                            stream.consume(length);
                        }
                        file = stream.into_inner().into_inner();
                    }
                }
                self.check(&file).await?;
                partial.observed = 0;
                source.record_source(expected);
                Ok(())
            };
        tokio::select! {
            result = read => result?,
            error = cancellation.ended() => return Err(error),
        }
        cancellation.check()
    }
}
