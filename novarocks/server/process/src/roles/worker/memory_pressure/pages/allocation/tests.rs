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

use super::*;

const MIB: u64 = 1 << 20;

fn fixture(g: u64) -> (PageWindow, WorkerMemoryLayout) {
    let p = 3 * MIB;
    (
        PageWindow {
            plan: PagePlan::Normal,
            backend_index: 0,
            directory: Default::default(),
            root: Default::default(),
            participants: vec![],
            process_bytes: p,
            page_bytes: g,
            chunks: vec![MIB, 2 * MIB],
            budget_bytes: p + 3 * g,
            other_bytes: MIB,
        },
        WorkerMemoryLayout::new(p, Some(MIB), Some(MIB)).unwrap(),
    )
}

#[test]
fn preflight_rejects_wrong_layout_or_classes_without_allocating() {
    let (mut window, layout) = fixture(4096);
    let checked = |w: &PageWindow| Layout::checked(w, layout, 4096, 4096, |bytes| bytes);
    let expected = checked(&window).unwrap();
    assert_eq!(expected.x, 3 * MIB);
    assert_eq!(expected.y, 3 * MIB);
    assert!(
        expected
            .chunks
            .iter()
            .all(|c| c.request + ATTRIBUTION_TOKEN_BYTES == c.inner)
    );
    assert!(Layout::checked(&window, layout, 4096, 16384, |bytes| bytes).is_err());
    assert!(Layout::checked(&window, layout, 4096, 4096, |_| 0).is_err());
    assert!(Layout::checked(&window, layout, 4096, 4096, |bytes| bytes + 4096).is_err());
    assert!(Layout::checked(&window, layout, 4096, 4096, |_| usize::MAX).is_err());
    window.chunks.reverse();
    assert!(checked(&window).is_err());
    window.chunks.reverse();
    window.other_bytes = u64::MAX;
    assert!(checked(&window).is_err());
    window.other_bytes = 0;
    window.budget_bytes -= 1;
    assert!(checked(&window).is_err());
}

#[cfg(feature = "jemalloc")]
#[test]
fn linked_allocator_checks_the_class_cliff_and_live_ordinary_allocations() {
    let (os, jem) = pages().unwrap();
    let (window, layout) = fixture(os.max(jem) as u64);
    // The linked allocator can disable geometric rounding for large
    // requests. Inspect that independent policy before checking nallocx.
    // SAFETY: the read-only key is NUL terminated and exposes a C bool.
    let by_page =
        unsafe { tikv_jemalloc_ctl::raw::read::<bool>(b"opt.disable_large_size_classes\0") }
            .unwrap();
    let process = 1206 * MIB as usize;
    let single = process * 9 / 10;
    let page_rounded = single.div_ceil(jem) * jem;
    let geometric = single.div_ceil(256 * MIB as usize) * (256 * MIB as usize);
    assert!(geometric > process && page_rounded < process);
    assert_eq!(
        size_class(single),
        if by_page { page_rounded } else { geometric }
    );
    let inspected = Layout::inspect(&window, layout).unwrap();
    let touched = std::cell::Cell::new(0);
    let before = std::cell::Cell::new(None);
    let held = inspected
        .allocate(
            || Ok(()),
            || {
                touched.set(touched.get() + 1);
                Ok(())
            },
            || {
                before.set(Some(touched.get()));
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(
        before.get(),
        Some(inspected.chunks[0].request.div_ceil(os)),
        "every smaller extent is written before the largest one starts"
    );
    for (chunk, buffer) in inspected.chunks.iter().zip(&held) {
        assert_eq!(buffer.capacity(), chunk.request);
        assert!(buffer.is_empty());
        assert_eq!(chunk.usable, chunk.inner);
    }
    assert_eq!(held.len(), 2);
}

#[cfg(feature = "jemalloc")]
#[test]
fn premature_submission_or_stop_abandons_the_partially_touched_list() {
    let (os, jem) = pages().unwrap();
    let (window, layout) = fixture(os.max(jem) as u64);
    let inspected = Layout::inspect(&window, layout).unwrap();
    let first = inspected.chunks[0].request.div_ceil(os);
    for (stop, reason) in [(1, "cancelled"), (first + 1, "submitted")] {
        let mut visited = 0;
        let result = inspected.allocate(
            || Ok(()),
            || {
                visited += 1;
                if visited == stop {
                    Err(io::Error::other(reason))
                } else {
                    Ok(())
                }
            },
            || Ok(()),
        );
        assert_eq!(result.unwrap_err().to_string(), reason);
        assert_eq!(visited, stop);
    }
}
