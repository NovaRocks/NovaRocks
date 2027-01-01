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

//! Only normalized operations inside the approved warehouse reach the host FS.
use std::sync::Arc;

use super::{Session, check_key, denied};
use futures::StreamExt;
use novarocks_fs::{
    BoundFile, FileError, FileErrorKind, FileIdentity, FileReadRange, FileReference, FsListStream,
};
use opendal::raw::{
    OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite, RpCreateDir,
    RpPresign, RpRead, RpRename, RpStat, Service, ServiceInfo, oio,
};
use opendal::{
    Buffer, BytesRange, Capability, Error, ErrorKind, MetadataBuilder, OperationContext, Result,
};
use tokio::sync::{Mutex, OnceCell};

pub(super) fn error(source: FileError) -> Error {
    let kind = match source.kind() {
        FileErrorKind::Permission => ErrorKind::PermissionDenied,
        FileErrorKind::NotFound => ErrorKind::NotFound,
        FileErrorKind::Unsupported => ErrorKind::Unsupported,
        FileErrorKind::Conflict => ErrorKind::ConditionNotMatch,
        _ => ErrorKind::Unexpected,
    };
    Error::new(kind, "managed Paimon storage operation failed").set_source(source)
}

fn unsupported() -> Error {
    Error::new(ErrorKind::Unsupported, "read-only Paimon storage")
}

pub(super) struct ReadOnly(Arc<Session>);

impl std::fmt::Debug for ReadOnly {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Paimon read-only service")
    }
}

impl ReadOnly {
    pub(super) fn new(session: Arc<Session>) -> Self {
        Self(session)
    }

    fn location(&self, path: &str) -> Result<String> {
        self.0.stop.check().map_err(error)?;
        let root = self.0.installation.warehouse();
        if path == "/" || path.is_empty() {
            return Ok(format!("{}/", root.uri()));
        }
        check_key(path).map_err(error)?;
        let location = format!("{}/{path}", root.uri());
        if root.relative(&location).map_err(error)? != path {
            return Err(error(denied()));
        }
        Ok(location)
    }
}

impl Service for ReadOnly {
    type Reader = oio::StreamReader<Reader>;
    type Writer = ();
    type Lister = Listing;
    type Deleter = ();
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        ServiceInfo::new("paimon-managed", "/", "authorized")
    }

    fn capability(&self) -> Capability {
        Capability {
            read: true,
            read_with_suffix: true,
            stat: true,
            list: true,
            list_with_recursive: true,
            ..Default::default()
        }
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        if path.ends_with('/') || path.is_empty() {
            let mut list = self.list(ctx, path, OpList::default())?;
            if oio::List::next(&mut list).await?.is_none() {
                return Err(Error::new(
                    ErrorKind::NotFound,
                    "Paimon directory is empty or missing",
                ));
            }
            return Ok(RpStat::new(MetadataBuilder::dir().build()));
        }
        let file = self.0.bind(&self.location(path)?).await.map_err(error)?;
        Ok(RpStat::new(
            MetadataBuilder::file(file.identity().file_size()).build(),
        ))
    }

    fn read(&self, _: &OperationContext, path: &str, _: OpRead) -> Result<Self::Reader> {
        if path.is_empty() || path.ends_with('/') {
            return Err(Error::new(
                ErrorKind::IsADirectory,
                "a data object is required",
            ));
        }
        Ok(oio::StreamReader::new(Reader {
            session: self.0.clone(),
            location: self.location(path)?,
            file: OnceCell::new(),
        }))
    }

    fn list(&self, _: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let mut prefix = self.location(path)?;
        if !prefix.ends_with('/') {
            prefix.push('/');
        }
        Ok(Listing {
            session: self.0.clone(),
            prefix,
            recursive: args.recursive(),
            entries: Mutex::new(None),
        })
    }

    async fn create_dir(
        &self,
        _: &OperationContext,
        _: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        Err(unsupported())
    }
    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<()> {
        Err(unsupported())
    }
    fn delete(&self, _: &OperationContext) -> Result<()> {
        Err(unsupported())
    }
    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<()> {
        Err(unsupported())
    }
    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        Err(unsupported())
    }
    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        Err(unsupported())
    }
}

impl Session {
    async fn bind(&self, location: &str) -> novarocks_fs::FileResult<BoundFile> {
        let access = self
            .installation
            .resolve(location, &self.request, &self.stop)
            .await?;
        let unknown = access.bind_location(location, FileIdentity::new(location, 0, None))?;
        let size = match &self.ranges {
            None => unknown.stat(&self.stop).await?,
            Some(binding) => {
                binding
                    .stat_wait(unknown, self.stop.clone())
                    .await?
                    .size_ready()
                    .await?
            }
        };
        self.stop.check()?;
        let file = access.bind_location(location, FileIdentity::new(location, size, None))?;
        let reference = FileReference::ConditionalObject;
        let pinned = match &self.ranges {
            None => file.pin_reference(reference, &self.stop).await?,
            Some(binding) => {
                let identity = binding
                    .pin_reference(file, reference, self.stop.clone())
                    .await?;
                access.bind_location(location, identity)?
            }
        };
        self.stop.check()?;
        Ok(pinned)
    }
}

pub(super) struct Reader {
    session: Arc<Session>,
    location: String,
    file: OnceCell<BoundFile>,
}

impl oio::StreamRead for Reader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        self.session.stop.check().map_err(error)?;
        let file = self
            .file
            .get_or_try_init(|| self.session.bind(&self.location))
            .await
            .map_err(error)?;
        let size = file.identity().file_size();
        let total = usize::try_from(size)
            .map_err(|_| Error::new(ErrorKind::RangeNotSatisfied, "unsupported file length"))?;
        let range = range.to_content_range(total)?;
        let body = Body {
            session: self.session.clone(),
            file: file.clone(),
            offset: range.start as u64,
            end: range.end as u64,
        };
        Ok((
            RpRead::new(MetadataBuilder::file(size).build()),
            Box::new(body),
        ))
    }
}

struct Body {
    session: Arc<Session>,
    file: BoundFile,
    offset: u64,
    end: u64,
}

impl oio::ReadStream for Body {
    async fn read(&mut self) -> Result<Buffer> {
        let stop = &self.session.stop;
        stop.check().map_err(error)?;
        if self.offset == self.end {
            return Ok(Buffer::new());
        }
        // Bound each delivery to one host range segment, including whole-file reads.
        let length = (self.end - self.offset).min(super::RANGE_BYTES);
        let range = FileReadRange::bounded(self.offset, length).map_err(error)?;
        let start = std::time::Instant::now();
        let bytes = match &self.session.ranges {
            Some(binding) => {
                let mut read = binding
                    .start_wait(self.file.clone(), range, stop.clone())
                    .await
                    .map_err(error)?;
                read.result_ready().await.map_err(error)?
            }
            None => self.file.read(range, stop).await.map_err(error)?,
        };
        if bytes.len() as u64 != length {
            return Err(error(FileError::new(
                FileErrorKind::Corrupt,
                "short Paimon object read",
            )));
        }
        use std::sync::atomic::Ordering::Relaxed;
        let io = &self.session.delivered;
        io.requests.fetch_add(1, Relaxed);
        io.nanos.fetch_add(
            start.elapsed().as_nanos().try_into().unwrap_or(u64::MAX),
            Relaxed,
        );
        io.bytes.fetch_add(length, Relaxed);
        self.offset += length;
        Ok(Buffer::from(bytes))
    }
}

pub(super) struct Listing {
    session: Arc<Session>,
    prefix: String,
    recursive: bool,
    // The OpenDAL lister is Sync. Only its exclusive next method polls the host stream.
    entries: Mutex<Option<FsListStream>>,
}

impl oio::List for Listing {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        let session = &self.session;
        session.stop.check().map_err(error)?;
        let entries = self.entries.get_mut();
        if entries.is_none() {
            let access = session
                .installation
                .resolve(&self.prefix, &session.request, &session.stop)
                .await
                .map_err(error)?;
            *entries = Some(tokio::select! {
                failure = session.stop.ended() => return Err(error(failure)),
                result = access.list_location(&self.prefix, self.recursive, &session.stop) => result.map_err(error)?,
            });
        }
        let stream = entries.as_mut().expect("initialized listing");
        loop {
            let next = tokio::select! {
                failure = session.stop.ended() => return Err(error(failure)),
                item = stream.next() => item,
            };
            session.stop.check().map_err(error)?;
            let Some(item) = next else { return Ok(None) };
            let (uri, len, dir, ..) = item.map_err(error)?.into_parts();
            if !uri.starts_with(&self.prefix) {
                return Err(error(denied()));
            }
            if uri == self.prefix {
                continue;
            }
            let relative = session
                .installation
                .warehouse()
                .relative(&uri)
                .map_err(error)?;
            let meta = if dir {
                MetadataBuilder::dir()
            } else {
                MetadataBuilder::file(len)
            }
            .build();
            return Ok(Some(oio::Entry::new(relative, meta)));
        }
    }
}
