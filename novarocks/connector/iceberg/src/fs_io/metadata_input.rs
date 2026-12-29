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

//! One SDK InputFile owns its authorized source and any pinned hit. In
//! particular, the metadata reservation between metadata() and read() may
//! suspend, and the cache may evict that entry while the reader is asleep.

use super::{
    ConnectorError, Error, ErrorKind, IcebergFsAccess, IcebergFsStorage, Result, check_read_active,
};
use bytes::Bytes;
use novarocks_fs::file_system_cache::{MemoryStore, MetadataKey};
use std::ops::Range;
use std::sync::{Arc, OnceLock};

pub(super) type InputSlot = Arc<tokio::sync::OnceCell<Arc<PreparedRead>>>;

use novarocks_fs::{BoundFile, FileCancellation, FileIdentity, FileReadRange, FileReference};

pub(super) enum PreparedRead {
    Memory(MemoryRead),
    Disk {
        access: IcebergFsAccess,
        file: Box<BoundFile>,
        stop: FileCancellation,
    },
}

pub(super) struct MemoryRead {
    pub(super) access: IcebergFsAccess,
    key: MetadataKey,
    store: Arc<MemoryStore>,
    length: OnceLock<u64>,
    bytes: OnceLock<Bytes>,
}

impl std::fmt::Debug for MemoryRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedRead")
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}

impl IcebergFsStorage {
    pub(super) async fn prepared_input(&self, path: &str) -> Result<Option<Arc<PreparedRead>>> {
        let (Some(slot), Some(binding)) = (&self.input, &self.binding) else {
            return Ok(None);
        };
        let input = slot
            .get_or_try_init(|| async {
                if binding.disk_enabled() {
                    let (handle, _) =
                        binding
                            .authorized_metadata_access(path)
                            .await
                            .map_err(|e| {
                                Error::new(
                                    ErrorKind::DataInvalid,
                                    "metadata source authorization failed",
                                )
                                .with_source(e)
                            })?;
                    self.check_read_active("prepare metadata")?;
                    let stop = binding
                        .request_context()
                        .map(FileCancellation::from_connector_request)
                        .unwrap_or_default();
                    let bind = |len| {
                        handle
                            .bind_location(path, FileIdentity::new(path, len, None))
                            .map_err(disk_error)
                    };
                    let len = bind(0)?.stat(&stop).await.map_err(disk_error)?;
                    let file = bind(len)?
                        .pin_reference(FileReference::Metadata, &stop)
                        .await
                        .map_err(disk_error)?;
                    return Ok(Arc::new(PreparedRead::Disk {
                        access: IcebergFsAccess::new(handle),
                        file: Box::new(file),
                        stop,
                    }));
                }
                let (handle, key, store) =
                    binding.authorized_metadata(path).await.map_err(|e| {
                        Error::new(
                            ErrorKind::DataInvalid,
                            "metadata source authorization failed",
                        )
                        .with_source(e)
                    })?;
                self.check_read_active("prepare metadata")?;
                let bytes = OnceLock::new();
                let length = OnceLock::new();
                if let Some(hit) = store.lookup(&key) {
                    let _ = length.set(hit.len() as u64);
                    let _ = bytes.set(hit);
                }
                Ok::<_, Error>(Arc::new(PreparedRead::Memory(MemoryRead {
                    access: IcebergFsAccess::new(handle),
                    key,
                    store,
                    length,
                    bytes,
                })))
            })
            .await?;
        Ok(Some(input.clone()))
    }

    pub(super) fn invalidation(&self, path: &str, prefix: bool) -> Option<Invalidation> {
        let store = self.binding.as_ref()?.metadata_store()?;
        Some(Invalidation {
            store: store.clone(),
            path: path.to_owned(),
            prefix,
        })
    }
}

/// A failed write may already be visible. Forget copies on either exit.
pub(super) struct Invalidation {
    store: Arc<MemoryStore>,
    path: String,
    prefix: bool,
}

impl Drop for Invalidation {
    fn drop(&mut self) {
        if self.prefix {
            self.store.invalidate_prefix(&self.path)
        } else {
            self.store.invalidate(&self.path)
        }
    }
}

fn disk_error(error: novarocks_fs::FileError) -> Error {
    Error::new(ErrorKind::DataInvalid, "metadata file read failed")
        .with_source(crate::file_reader::map_file_error(error))
}

impl std::fmt::Debug for PreparedRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedRead").finish_non_exhaustive()
    }
}
impl PreparedRead {
    pub(super) fn access(&self) -> &IcebergFsAccess {
        match self {
            Self::Memory(m) => &m.access,
            Self::Disk { access, .. } => access,
        }
    }
    pub(super) fn relative(&self) -> Result<&str> {
        self.access()
            .single_relative_path()
            .map_err(|e| Error::new(ErrorKind::DataInvalid, e))
    }
    pub(super) async fn size(&self) -> Result<u64> {
        match self {
            Self::Memory(m) => m.size().await,
            Self::Disk { file, .. } => Ok(file.identity().file_size()),
        }
    }
    pub(super) async fn read(
        &self,
        range: Option<Range<u64>>,
        control: Option<&Arc<dyn super::ConnectorOperationControl>>,
    ) -> Result<Bytes> {
        let (file, stop) = match self {
            Self::Memory(m) => return m.read(range, control).await,
            Self::Disk { file, stop, .. } => (file, stop),
        };
        check_read_active(control, "metadata input")?;
        let range = match range {
            Some(r) if r.start > r.end || r.end > file.identity().file_size() => {
                return Err(invalid_range());
            }
            Some(r) if r.is_empty() => return Ok(Bytes::new()),
            Some(r) => FileReadRange::bounded(r.start, r.end - r.start).map_err(disk_error)?,
            None => FileReadRange::WholeFile,
        };
        let data = file.read(range, stop).await.map_err(disk_error)?;
        check_read_active(control, "metadata read")?;
        Ok(data)
    }
}

impl MemoryRead {
    pub(super) fn relative(&self) -> Result<&str> {
        self.access
            .single_relative_path()
            .map_err(|e| Error::new(ErrorKind::DataInvalid, e))
    }

    fn failure(&self, message: &'static str, error: crate::opendal::Error) -> Error {
        self.store.record_failure(self.key.catalog());
        Error::new(ErrorKind::DataInvalid, message).with_source(ConnectorError::from(
            novarocks_fs::map_object_store_listing_error(error),
        ))
    }

    pub(super) async fn size(&self) -> Result<u64> {
        if let Some(len) = self.length.get() {
            return Ok(*len);
        }
        let metadata = self
            .access
            .operator()
            .stat(self.relative()?)
            .await
            .map_err(|e| self.failure("fs metadata stat failed", e))?;
        self.remember_size(metadata.content_length())
    }

    fn remember_size(&self, size: u64) -> Result<u64> {
        if *self.length.get_or_init(|| size) != size {
            self.store.record_failure(self.key.catalog());
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Immutable Iceberg metadata changed size",
            ));
        }
        Ok(size)
    }

    pub(super) async fn read(
        &self,
        range: Option<Range<u64>>,
        control: Option<&Arc<dyn super::ConnectorOperationControl>>,
    ) -> Result<Bytes> {
        let catalog = self.key.catalog();
        if let Some(hit) = self.bytes.get() {
            let data = slice(hit, range)?;
            self.store.record_read(catalog, data.len() as u64, 0);
            return Ok(data);
        }
        if let (Some(range), Some(size)) = (&range, self.length.get())
            && range.end > *size
        {
            return Err(invalid_range());
        }
        // Never expand a range based on a caller's placeholder length.
        let expansion = range
            .as_ref()
            .and_then(|_| self.length.get())
            .and_then(|&size| self.store.try_expand(size));
        let op = self.access.operator();
        let path = self.relative()?;
        if let Some(span) = &range
            && expansion.is_none()
        {
            let data = op
                .read_with(path)
                .range(span.clone())
                .await
                .map_err(|e| self.failure("fs metadata range failed", e))?
                .to_bytes();
            self.store.record_bypass(catalog);
            if data.len() as u64 != span.end - span.start {
                self.store.record_failure(catalog);
                self.store.record_failed_bytes(catalog, data.len() as u64);
                return Err(invalid_range());
            }
            self.store.record_read(catalog, 0, data.len() as u64);
            check_read_active(control, "metadata range")?;
            return Ok(data);
        }
        let data = op
            .read(path)
            .await
            .map_err(|e| self.failure("fs metadata read failed", e))?
            .to_bytes();
        let size = data.len() as u64;
        self.remember_size(size).inspect_err(|_| {
            self.store.record_failed_bytes(catalog, size);
        })?;
        self.store.record_read(catalog, 0, size);
        let result = slice(&data, range)?;
        check_read_active(control, "metadata read")?;
        drop(expansion);
        if self.store.accepts(size) {
            // A cold whole-file load delivers the requested slice through
            // the cache too. Lookup hits and delivered bytes are distinct.
            self.store.record_read(catalog, result.len() as u64, 0);
            self.store.publish(self.key.clone(), data.clone());
            let _ = self.bytes.set(data);
        } else {
            self.store.record_bypass(catalog)
        }
        Ok(result)
    }
}

fn invalid_range() -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        "Iceberg metadata range exceeds the immutable file",
    )
}

fn slice(data: &Bytes, range: Option<Range<u64>>) -> Result<Bytes> {
    let Some(span) = range else {
        return Ok(data.clone());
    };
    if span.start > span.end || span.end > data.len() as u64 {
        return Err(invalid_range());
    }
    Ok(data.slice(span.start as usize..span.end as usize))
}
