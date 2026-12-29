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

//! Size the installed Rust allocator's inner requests, including the
//! attribution footer. Never turn allocator slack into a writable slice.
use super::*;
use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES};

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.to_owned())
}

#[cfg(feature = "jemalloc")]
fn pages() -> io::Result<(usize, usize)> {
    // SAFETY: sysconf has no pointer input. jemalloc 5 exposes arenas.page
    // as a read-only size_t on the allocator linked into this process.
    let os = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
        .map_err(|_| invalid("unknown OS page size"))?;
    // SAFETY: arenas.page is a size_t. The key includes the trailing NUL.
    let jem = unsafe { tikv_jemalloc_ctl::raw::read::<usize>(b"arenas.page\0") }
        .map_err(|error| io::Error::other(format!("jemalloc page read: {error}")))?;
    Ok((os, jem))
}

#[cfg(not(feature = "jemalloc"))]
fn pages() -> io::Result<(usize, usize)> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "physical pressure requires jemalloc",
    ))
}

#[cfg(feature = "jemalloc")]
fn size_class(bytes: usize) -> usize {
    // SAFETY: the inspected byte layout is positive and representable.
    // tikv-jemallocator passes no flags for u8 buffers of this size.
    unsafe { tikv_jemalloc_sys::nallocx(bytes, 0) }
}
#[cfg(not(feature = "jemalloc"))]
fn size_class(_: usize) -> usize {
    0
}

#[cfg(feature = "jemalloc")]
fn usable(buffer: &mut Vec<u8>) -> usize {
    // SAFETY: this nonempty allocation remains live across the query.
    // AttributingAllocator returns the original jemalloc base pointer.
    unsafe { tikv_jemalloc_sys::sallocx(buffer.as_mut_ptr().cast(), 0) }
}
#[cfg(not(feature = "jemalloc"))]
fn usable(_: &mut Vec<u8>) -> usize {
    0
}

#[derive(Debug, serde::Serialize)]
struct Chunk {
    request: usize,
    inner: usize,
    usable: usize,
}

#[derive(Debug, serde::Serialize)]
pub(super) struct Layout {
    os_page_bytes: usize,
    jemalloc_page_bytes: usize,
    page_bytes: usize,
    chunks: Vec<Chunk>,
    x: u64,
    y: u64,
    m: u64,
}

impl Layout {
    pub(super) fn inspect(window: &PageWindow, layout: WorkerMemoryLayout) -> io::Result<Self> {
        let (os, jem) = pages()?;
        Self::checked(window, layout, os, jem, size_class)
    }

    fn checked(
        window: &PageWindow,
        layout: WorkerMemoryLayout,
        os: usize,
        jem: usize,
        class: impl Fn(usize) -> usize,
    ) -> io::Result<Self> {
        let page = os.max(jem);
        if !os.is_power_of_two()
            || !jem.is_power_of_two()
            || page as u64 != window.page_bytes
            || layout.process_bound_bytes() != window.process_bytes
            || layout.cache_budget_bytes() != 0
            || window.chunks.is_empty()
        {
            return Err(invalid("incompatible Worker page sizes or memory layout"));
        }
        let mut chunks = Vec::new();
        chunks
            .try_reserve_exact(window.chunks.len())
            .map_err(io::Error::other)?;
        let mut x = 0u64;
        let mut y = 0u64;
        for &bytes in &window.chunks {
            let inner = usize::try_from(bytes)
                .map_err(|_| invalid("page request does not fit the Worker"))?;
            if !inner.is_power_of_two()
                || inner < page
                || inner as u64 <= x
                || inner > isize::MAX as usize
            {
                return Err(invalid(
                    "requests must be the ascending binary page decomposition",
                ));
            }
            // The wrapper writes the last eight bytes and returns the same base.
            // Asking Vec for the entire extent would cross a size class.
            let request = inner
                .checked_sub(ATTRIBUTION_TOKEN_BYTES)
                .filter(|&n| n >= ATTRIBUTION_THRESHOLD_BYTES)
                .ok_or_else(|| invalid("page request cannot hold attribution metadata"))?;
            let usable = class(inner);
            if usable < inner {
                return Err(invalid("unavailable jemalloc size class"));
            }
            x = x
                .checked_add(bytes)
                .ok_or_else(|| invalid("request sum overflow"))?;
            y = y
                .checked_add(usable as u64)
                .ok_or_else(|| invalid("size class sum overflow"))?;
            chunks.push(Chunk {
                request,
                inner,
                usable,
            });
        }
        // One descriptor page and at most one extra page per large extent
        // for jemalloc's cache-oblivious offset. Y already includes all tags.
        if (size_of::<Chunk>() + size_of::<Vec<u8>>()) * chunks.len() > page {
            return Err(invalid("page action descriptor budget exceeded"));
        }
        let m = window
            .page_bytes
            .checked_mul(chunks.len() as u64 + 1)
            .ok_or_else(|| invalid("metadata overflow"))?;
        let action = y
            .checked_add(m)
            .filter(|&n| n <= window.budget_bytes)
            .ok_or_else(|| invalid("page action exceeds the frozen budget"))?;
        let total = action
            .checked_add(window.other_bytes)
            .ok_or_else(|| invalid("page working set overflow"))?;
        let p = u128::from(window.process_bytes);
        let g = u128::from(window.page_bytes);
        // The process protection line is not a physical hard ceiling. Only
        // sub-limit fixtures require the declared resident set to stay below it.
        let valid = match window.plan {
            PagePlan::Correction => x > layout.headroom_bytes() && u128::from(total) * 10 < 9 * p,
            PagePlan::Overlap => {
                u128::from(x) == 9 * p / (10 * g) * g
                    && y <= layout.headroom_bytes()
                    && u128::from(total) < p
            }
            _ => u128::from(x) == p.div_ceil(g) * g,
        };
        if !valid {
            return Err(invalid(
                "page action does not satisfy the selected pressure interval",
            ));
        }
        Ok(Self {
            os_page_bytes: os,
            jemalloc_page_bytes: jem,
            page_bytes: page,
            chunks,
            x,
            y,
            m,
        })
    }

    pub(super) fn evidence(&self) -> Value {
        json!(self)
    }

    pub(super) fn allocate(
        &self,
        mut current: impl FnMut() -> io::Result<()>,
        mut check: impl FnMut() -> io::Result<()>,
        before_largest: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<Vec<Vec<u8>>> {
        let mut before_largest = Some(before_largest);
        let mut held = Vec::new();
        held.try_reserve_exact(self.chunks.len())
            .map_err(io::Error::other)?;
        for (index, chunk) in self.chunks.iter().enumerate() {
            // The extents ascend, so the last one is the largest.
            if index + 1 == self.chunks.len()
                && let Some(before_largest) = before_largest.take()
            {
                before_largest()?;
            }
            current()?;
            let mut data = Vec::new();
            data.try_reserve_exact(chunk.request)
                .map_err(io::Error::other)?;
            if data.capacity() != chunk.request || usable(&mut data) != chunk.usable {
                return Err(invalid(
                    "live allocation differs from the inspected jemalloc class",
                ));
            }
            held.push(data);
            let allocation = held.last_mut().expect("newly retained allocation");
            // Never set the initialized length or expose untouched bytes.
            for byte in allocation
                .spare_capacity_mut()
                .iter_mut()
                .step_by(self.os_page_bytes)
            {
                check()?;
                std::hint::black_box(byte.write(1));
            }
        }
        current()?;
        Ok(held)
    }
}

#[cfg(test)]
mod tests;
