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

//! One authorized lookup per request. No reader buffer is retained by a fill.
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};

use super::plan::{holes, segments};
use super::store::PageFill;
use super::{DiskFileKey, DiskScope, DiskStore, PageKey};
use crate::{BoundFile, FileCancellation, FileError, FileErrorKind, FileResult};

#[derive(Default)]
pub(crate) struct DiskCounters {
    hits: AtomicU64,
    misses: AtomicU64,
    bypasses: AtomicU64,
    cached: AtomicU64,
    external: AtomicU64,
    failed: AtomicU64,
}

#[derive(Clone, Debug, Default)]
pub struct DiskCatalogStats {
    pub hits: u64,
    pub misses: u64,
    pub bypasses: u64,
    pub bytes_read_from_cache: u64,
    pub bytes_read_externally: u64,
    pub failed_read_bytes: u64,
}

impl DiskCounters {
    pub(crate) fn accept(&self, bytes: usize) {
        self.cached.fetch_add(bytes as u64, Relaxed);
    }

    pub(crate) fn external(&self, bytes: usize) {
        self.external.fetch_add(bytes as u64, Relaxed);
    }

    pub(crate) fn failed(&self, bytes: usize) {
        self.failed.fetch_add(bytes as u64, Relaxed);
    }
}

/// The connector supplies a fresh authorization before attaching this
/// installation to a read. No storage client is retained by the store.
pub struct DiskBinding {
    pub(crate) counters: Arc<DiskCounters>,
    store: Arc<DiskStore>,
    scope: DiskScope,
    allowed: Option<Range<u64>>,
}

impl DiskBinding {
    pub(crate) fn check_range(&self, range: &Range<u64>) -> FileResult<()> {
        if self
            .allowed
            .as_ref()
            .is_some_and(|allowed| range.start < allowed.start || range.end > allowed.end)
        {
            return Err(FileError::new(
                FileErrorKind::Permission,
                "file request exceeds authorized range",
            ));
        }
        Ok(())
    }

    pub(crate) fn check_unbounded(&self) -> FileResult<()> {
        if self.allowed.is_some() {
            return Err(FileError::new(
                FileErrorKind::Permission,
                "unbounded read requires whole-file authorization",
            ));
        }
        Ok(())
    }
}

impl DiskStore {
    pub fn bind(
        self: &Arc<Self>,
        scope: DiskScope,
        allowed: Option<Range<u64>>,
    ) -> Arc<DiskBinding> {
        // Retry optional index memory on a later authorized input, never on
        // metrics collection or in the allocator's pressure callback.
        self.resume();
        let counters = self.observation.run(|| {
            self.meters
                .lock()
                .expect("disk cache metrics")
                .entry(scope.catalog().to_owned())
                .or_default()
                .clone()
        });
        Arc::new(DiskBinding {
            counters,
            store: self.clone(),
            scope,
            allowed,
        })
    }

    pub fn catalog_stats(&self) -> BTreeMap<String, DiskCatalogStats> {
        self.meters
            .lock()
            .expect("disk cache metrics")
            .iter()
            .map(|(name, counters)| {
                (
                    name.clone(),
                    DiskCatalogStats {
                        hits: counters.hits.load(Relaxed),
                        misses: counters.misses.load(Relaxed),
                        bypasses: counters.bypasses.load(Relaxed),
                        bytes_read_from_cache: counters.cached.load(Relaxed),
                        bytes_read_externally: counters.external.load(Relaxed),
                        failed_read_bytes: counters.failed.load(Relaxed),
                    },
                )
            })
            .collect()
    }
}

// The range service owns the job and window until the underlying I/O exits.
// Hand off the executor core while doing synchronous positioned disk I/O.
pub(super) fn local_io<T>(step: impl FnOnce() -> T) -> T {
    if tokio::runtime::Handle::try_current()
        .is_ok_and(|rt| rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        tokio::task::block_in_place(step)
    } else {
        step()
    }
}

pub(crate) struct PageRead {
    request: Range<u64>,
    allowed: Range<u64>,
    size: u64,
    key: DiskFileKey,
    binding: Arc<DiskBinding>,
}

impl PageRead {
    pub(crate) fn prepare(file: &BoundFile, request: Range<u64>) -> FileResult<Option<Self>> {
        let Some(binding) = file.disk_binding() else {
            return Ok(None);
        };
        let size = file.identity().file_size();
        if request.start > request.end || request.end > size {
            return Err(FileError::new(
                FileErrorKind::Corrupt,
                "page request exceeds bound file length",
            ));
        }
        let allowed = binding.allowed.clone().unwrap_or(0..size);
        binding.check_range(&request)?;
        let page = binding.store.page_size();
        let key = binding.scope.file(file, page);
        let Some(key) = key.filter(|_| binding.store.can_fill(1)) else {
            binding.counters.bypasses.fetch_add(1, Relaxed);
            return Ok(None);
        };
        Ok(Some(Self {
            request,
            allowed,
            size,
            key,
            binding: binding.clone(),
        }))
    }

    /// Return verified prefixes in place. Discard a partially copied page on
    /// checksum failure by making the source overwrite its entire projection.
    pub(crate) fn lookup(
        self,
        target: &mut [u8],
        present: Option<Range<u64>>,
        segment_size: usize,
        stop: &FileCancellation,
    ) -> FileResult<(Vec<PageSegment>, usize)> {
        let store = &self.binding.store;
        let page_size = store.page_size();
        let mut remaining = holes(self.request.clone(), present);
        let mut cached = 0;
        for gap in &mut remaining {
            while gap.start < gap.end {
                stop.check()?;
                let number = gap.start / page_size;
                let base = number * page_size;
                let len = page_size.min(self.size - base) as usize;
                let n = (gap.end.min(base + len as u64) - gap.start) as usize;
                let start = (gap.start - self.request.start) as usize;
                if !local_io(|| {
                    store.read(
                        self.key.page(number),
                        len,
                        (gap.start - base) as usize,
                        &mut target[start..start + n],
                    )
                }) {
                    self.binding.counters.misses.fetch_add(1, Relaxed);
                    break;
                }
                self.binding.counters.hits.fetch_add(1, Relaxed);
                gap.start += n as u64;
                cached += n;
            }
        }
        stop.check()?;
        remaining.retain(|gap| !gap.is_empty());
        let expand = remaining.iter().all(|gap| {
            [gap.start, gap.end - 1].into_iter().all(|pos| {
                let base = pos - pos % page_size;
                store.may_expand(
                    self.key.page(base / page_size),
                    page_size.min(self.size - base),
                )
            })
        });
        let plans = segments(
            &remaining,
            self.size,
            page_size,
            self.allowed,
            expand,
            segment_size,
        );
        let mut last: Option<Arc<Fill>> = None;
        let mut work = Vec::with_capacity(plans.len());
        for plan in plans {
            let mut fills = Vec::new();
            for range in plan.pages {
                // Ordered source segments can share only their boundary page.
                if last.as_ref().is_none_or(|fill| fill.range != range) {
                    let key = self.key.page(range.start / page_size);
                    last = Some(Arc::new(Fill {
                        range,
                        key,
                        writer: OnceLock::new(),
                    }));
                }
                fills.push(last.as_ref().expect("planned page").clone());
            }
            work.push(PageSegment {
                source: plan.source,
                targets: plan.targets,
                fills,
                store: store.clone(),
            });
        }
        Ok((work, cached))
    }

    pub(crate) async fn serial(
        self,
        file: &BoundFile,
        target: &mut [u8],
        limit: usize,
        stop: &FileCancellation,
    ) -> FileResult<usize> {
        let base = self.request.start;
        let (work, cached) = self.lookup(target, None, limit, stop)?;
        for segment in work {
            segment
                .run(file, stop, |offset, data| {
                    let start = (offset - base) as usize;
                    target[start..start + data.len()].copy_from_slice(data);
                })
                .await?;
        }
        stop.check()?;
        Ok(cached)
    }
}

struct Fill {
    range: Range<u64>,
    key: PageKey,
    writer: OnceLock<Option<Arc<PageFill>>>,
}

pub(crate) struct PageSegment {
    source: Range<u64>,
    pub(crate) targets: Vec<Range<u64>>,
    fills: Vec<Arc<Fill>>,
    store: Arc<DiskStore>,
}

impl PageSegment {
    pub(crate) async fn run(
        self,
        file: &BoundFile,
        stop: &FileCancellation,
        mut deliver: impl FnMut(u64, &[u8]) + Send,
    ) -> FileResult<()> {
        let mut consume = |offset: u64, bytes: &[u8]| {
            let end = offset + bytes.len() as u64;
            for target in &self.targets {
                let lo = offset.max(target.start);
                let hi = end.min(target.end);
                if lo < hi {
                    deliver(lo, &bytes[(lo - offset) as usize..(hi - offset) as usize]);
                }
            }
            if self.fills.is_empty() {
                return;
            }
            local_io(|| {
                self.store.observation.run(|| {
                    let first = self.fills.partition_point(|fill| fill.range.end <= offset);
                    for fill in &self.fills[first..] {
                        if fill.range.start >= end {
                            break;
                        }
                        let lo = offset.max(fill.range.start);
                        let hi = end.min(fill.range.end);
                        let writer = fill.writer.get_or_init(|| {
                            self.store
                                .reserve(fill.key, (fill.range.end - fill.range.start) as usize)
                        });
                        if let Some(writer) = writer {
                            writer.write(
                                (lo - fill.range.start) as usize,
                                &bytes[(lo - offset) as usize..(hi - offset) as usize],
                            );
                        }
                    }
                })
            });
        };
        let result = file
            .stream_segment(self.source.clone(), stop, &mut consume)
            .await;
        if !self.fills.is_empty() {
            // No channel, backing, permit or task reference crosses this boundary.
            let complete = result.is_ok();
            let observation = self.store.observation.clone();
            let source = self.source;
            let fills = self.fills;
            self.store.observation.run(|| {
                (self.store.submit)(Box::new(move || {
                    observation.run(|| {
                        for fill in &fills {
                            if let Some(Some(writer)) = fill.writer.get() {
                                if complete {
                                    let lo = source.start.max(fill.range.start) - fill.range.start;
                                    let hi = source.end.min(fill.range.end) - fill.range.start;
                                    writer.complete(lo as usize..hi as usize);
                                } else {
                                    writer.abort();
                                }
                            }
                        }
                    });
                }))
            });
        }
        result
    }
}
