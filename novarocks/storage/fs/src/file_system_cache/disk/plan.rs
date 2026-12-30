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

use std::ops::Range;

/// All ranges use absolute file offsets. A fill writes the intersection of
/// its full page and this segment's source, relative to the page start.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SegmentPlan {
    pub(crate) source: Range<u64>,
    pub(crate) targets: Vec<Range<u64>>,
    pub(crate) pages: Vec<Range<u64>>,
}

pub(crate) fn holes(request: Range<u64>, present: Option<Range<u64>>) -> Vec<Range<u64>> {
    let covered = present
        .filter(|range| !range.is_empty())
        .unwrap_or(request.end..request.end);
    [
        request.start..request.end.min(covered.start),
        request.start.max(covered.end)..request.end,
    ]
    .into_iter()
    .filter(|range| !range.is_empty())
    .collect()
}

/// The caller has checked each gap and removed its verified local prefix.
/// Align the ordered gaps before splitting so a shared page is read once.
pub(crate) fn segments(
    remaining: &[Range<u64>],
    file_size: u64,
    page_size: u64,
    allowed: Range<u64>,
    expand: bool,
    segment_size: usize,
) -> Vec<SegmentPlan> {
    let page_at = |offset: u64| {
        let start = offset - offset % page_size;
        start..start.saturating_add(page_size).min(file_size)
    };
    let mut sources: Vec<Range<u64>> = Vec::new();
    for gap in remaining.iter().filter(|range| !range.is_empty()) {
        let mut source = gap.clone();
        if expand {
            let aligned = page_at(gap.start).start..page_at(gap.end - 1).end;
            if allowed.start <= aligned.start && aligned.end <= allowed.end {
                source = aligned;
            }
        }
        if let Some(last) = sources.last_mut()
            && source.start <= last.end
        {
            last.end = last.end.max(source.end);
        } else {
            sources.push(source);
        }
    }

    let mut plans = Vec::new();
    for source in sources {
        let mut start = source.start;
        while start < source.end {
            let end = start.saturating_add(segment_size as u64).min(source.end);
            let targets = remaining
                .iter()
                .map(|gap| start.max(gap.start)..end.min(gap.end))
                .filter(|range| !range.is_empty())
                .collect();
            let mut pages = Vec::new();
            if expand {
                let mut offset = start;
                while offset < end {
                    let page = page_at(offset);
                    offset = page.end;
                    // An authorization boundary cannot make a partial page complete.
                    if source.start <= page.start && page.end <= source.end {
                        pages.push(page);
                    }
                }
            }
            plans.push(SegmentPlan {
                source: start..end,
                targets,
                pages,
            });
            start = end;
        }
    }
    plans
}
