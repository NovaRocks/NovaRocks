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
//! An access whose storage reads are recorded by exact range, and can be made
//! to fail.

use std::sync::{Arc, Mutex};

use novarocks_fs::FsAccessHandle;
use opendal::raw::{self, oio};

#[derive(Clone, Debug, Default)]
pub struct RangeReceipts {
    ranges: Arc<Mutex<Vec<std::ops::Range<u64>>>>,
    failure: Arc<Mutex<Option<opendal::ErrorKind>>>,
}

impl RangeReceipts {
    pub fn record_into(&self, access: &FsAccessHandle) -> FsAccessHandle {
        FsAccessHandle::new(
            access.access_domain(),
            access.scheme(),
            access.operator().layer(self.clone()),
            access.authority().map(str::to_string),
            access.root().map(str::to_string),
            access.paths().to_vec(),
        )
    }

    /// The ranges read since the last call.
    pub fn take(&self) -> Vec<std::ops::Range<u64>> {
        std::mem::take(&mut self.ranges.lock().unwrap())
    }

    /// Fail every later read with `failure`, or let them through again.
    pub fn fail_with(&self, failure: Option<opendal::ErrorKind>) {
        *self.failure.lock().unwrap() = failure;
    }
}

impl raw::Layer for RangeReceipts {
    fn apply_service(&self, inner: raw::Servicer) -> raw::Servicer {
        Arc::new(RecordedService {
            inner,
            receipts: self.clone(),
        })
    }
}

#[derive(Debug)]
struct RecordedService {
    inner: raw::Servicer,
    receipts: RangeReceipts,
}

impl raw::Service for RecordedService {
    type Reader = RecordedReader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> raw::ServiceInfo {
        raw::Service::info(&self.inner)
    }

    fn capability(&self) -> opendal::Capability {
        raw::Service::capability(&self.inner)
    }

    async fn create_dir(
        &self,
        ctx: &opendal::OperationContext,
        path: &str,
        args: raw::OpCreateDir,
    ) -> opendal::Result<raw::RpCreateDir> {
        raw::Service::create_dir(&self.inner, ctx, path, args).await
    }

    async fn stat(
        &self,
        ctx: &opendal::OperationContext,
        path: &str,
        args: raw::OpStat,
    ) -> opendal::Result<raw::RpStat> {
        raw::Service::stat(&self.inner, ctx, path, args).await
    }

    fn read(
        &self,
        ctx: &opendal::OperationContext,
        path: &str,
        args: raw::OpRead,
    ) -> opendal::Result<Self::Reader> {
        Ok(RecordedReader {
            inner: raw::Service::read(&self.inner, ctx, path, args)?,
            receipts: self.receipts.clone(),
        })
    }

    fn write(
        &self,
        ctx: &opendal::OperationContext,
        path: &str,
        args: raw::OpWrite,
    ) -> opendal::Result<Self::Writer> {
        raw::Service::write(&self.inner, ctx, path, args)
    }

    fn delete(&self, ctx: &opendal::OperationContext) -> opendal::Result<Self::Deleter> {
        raw::Service::delete(&self.inner, ctx)
    }

    fn list(
        &self,
        ctx: &opendal::OperationContext,
        path: &str,
        args: raw::OpList,
    ) -> opendal::Result<Self::Lister> {
        raw::Service::list(&self.inner, ctx, path, args)
    }

    fn copy(
        &self,
        ctx: &opendal::OperationContext,
        from: &str,
        to: &str,
        args: raw::OpCopy,
    ) -> opendal::Result<Self::Copier> {
        raw::Service::copy(&self.inner, ctx, from, to, args)
    }

    fn compose(
        &self,
        ctx: &opendal::OperationContext,
        to: &str,
        args: raw::OpCompose,
    ) -> opendal::Result<Self::Composer> {
        raw::Service::compose(&self.inner, ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &opendal::OperationContext,
        from: &str,
        to: &str,
        args: raw::OpRename,
    ) -> opendal::Result<raw::RpRename> {
        raw::Service::rename(&self.inner, ctx, from, to, args).await
    }

    async fn presign(
        &self,
        ctx: &opendal::OperationContext,
        path: &str,
        args: raw::OpPresign,
    ) -> opendal::Result<raw::RpPresign> {
        raw::Service::presign(&self.inner, ctx, path, args).await
    }
}

struct RecordedReader {
    inner: oio::Reader,
    receipts: RangeReceipts,
}

impl RecordedReader {
    fn record(&self, range: opendal::BytesRange) -> opendal::Result<()> {
        if let Some(kind) = *self.receipts.failure.lock().unwrap() {
            return Err(opendal::Error::new(kind, "injected range read failure"));
        }
        let end = range
            .size()
            .map_or(u64::MAX, |length| range.offset() + length);
        self.receipts
            .ranges
            .lock()
            .unwrap()
            .push(range.offset()..end);
        Ok(())
    }
}

impl oio::Read for RecordedReader {
    async fn open(
        &self,
        range: opendal::BytesRange,
    ) -> opendal::Result<(raw::RpRead, Box<dyn oio::ReadStreamDyn>)> {
        self.record(range)?;
        oio::Read::open(&self.inner, range).await
    }

    async fn read(
        &self,
        range: opendal::BytesRange,
    ) -> opendal::Result<(raw::RpRead, opendal::Buffer)> {
        self.record(range)?;
        oio::Read::read(&self.inner, range).await
    }
}
