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

//! One pre-admitted backing, shared with replay and in-flight response bodies.
use crate::json_bytes::BoundedJsonBytes;
use bytes::{Buf, Bytes, BytesMut};
use novarocks_result_types::{BorrowedPayloadSpan, RootProfileV1};
use novarocks_workload_control::{
    ResultPayloadBytes, ResultReplayBudget, ResultWindowAlias, WorkError,
};
use serde::Serialize;
use std::{collections::HashSet, io::Write, sync::Arc};

pub(crate) const PAGE_TARGET: usize = 1024 * 1024;
pub(crate) const PAGE_ENVELOPE_METADATA_BYTES: usize = crate::diagnostics::MAX_METADATA_JSON_BYTES;
pub(crate) const PAGE_ENVELOPE_RESERVE_BYTES: usize =
    crate::diagnostics::MAX_MESSAGE_JSON_BYTES + PAGE_ENVELOPE_METADATA_BYTES;
const PIPELINE_ENVELOPE_HEADROOM: u64 = (2 * PAGE_ENVELOPE_RESERVE_BYTES) as u64;

/// Each graph index is local to the selected output attempt. The flat fields
/// contain the stage ID and all other StageStats fields except for subStages.
pub(crate) trait StageTreeNode {
    type Fields: Serialize;

    fn fields(&self) -> &Self::Fields;
    fn upstream(&self) -> &[usize];
    fn stage_id(&self) -> &str;
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StageTreeUnavailable {
    InvalidGraph,
    UnrepresentableBound,
    InsufficientCapacity,
    ProcessReplayCapacity,
    OriginalWindowUnavailable,
    InvalidEncoding,
}

enum StageTreeStep {
    Open { stage: usize, follows_sibling: bool },
    Close,
}

struct StageTreeFrame<'a> {
    upstream: std::slice::Iter<'a, usize>,
    has_child: bool,
}

// Includes punctuation, all current Trino 484 StageStats field names,
// 11 maximal unsigned integers, two booleans, the longest stage state,
// and one optional sibling separator.
const STAGE_JSON_FIXED_BOUND: usize = br#"{"stageId":"","state":"SCHEDULING","done":false,"nodes":,"totalSplits":,"queuedSplits":,"runningSplits":,"completedSplits":,"cpuTimeMillis":,"wallTimeMillis":,"processedRows":,"processedBytes":,"physicalInputBytes":,"failedTasks":,"coordinatorOnly":false,"subStages":[]},"#.len()
    + 11 * 20;

/// Traverse frozen exchange edges in order. A shared upstream stage is
/// emitted under its first parent, including in a deep graph.
fn stage_tree_steps<S: StageTreeNode>(
    root: usize,
    stages: &[S],
) -> Result<(Vec<StageTreeStep>, usize), StageTreeUnavailable> {
    let root_stage = stages.get(root).ok_or(StageTreeUnavailable::InvalidGraph)?;
    let mut bound = stage_json_bound(root_stage)?;
    let mut steps = vec![StageTreeStep::Open {
        stage: root,
        follows_sibling: false,
    }];
    let mut visited = HashSet::from([root]);
    let mut stack = vec![StageTreeFrame {
        upstream: root_stage.upstream().iter(),
        has_child: false,
    }];
    while let Some(frame) = stack.last_mut() {
        let Some(&child) = frame.upstream.next() else {
            steps.push(StageTreeStep::Close);
            stack.pop();
            continue;
        };
        let node = stages
            .get(child)
            .ok_or(StageTreeUnavailable::InvalidGraph)?;
        if !visited.insert(child) {
            continue;
        }
        bound = bound
            .checked_add(stage_json_bound(node)?)
            .ok_or(StageTreeUnavailable::UnrepresentableBound)?;
        steps.push(StageTreeStep::Open {
            stage: child,
            follows_sibling: std::mem::replace(&mut frame.has_child, true),
        });
        stack.push(StageTreeFrame {
            upstream: node.upstream().iter(),
            has_child: false,
        });
    }
    Ok((steps, bound))
}

fn stage_json_bound(stage: &impl StageTreeNode) -> Result<usize, StageTreeUnavailable> {
    // JSON may turn each control byte into a six-byte escape.
    stage
        .stage_id()
        .len()
        .checked_mul(6)
        .and_then(|identifier| STAGE_JSON_FIXED_BOUND.checked_add(identifier))
        .ok_or(StageTreeUnavailable::UnrepresentableBound)
}

/// Obtain one nonblocking reservation of the complete bound before encoding
/// any stage. The encoded Bytes and all of its slices own that reservation.
pub(crate) fn try_stage_tree<S: StageTreeNode>(
    root: usize,
    stages: &[S],
    budget: &ResultReplayBudget,
    protected_minimum: u64,
) -> Result<Bytes, StageTreeUnavailable> {
    let (steps, bound) = stage_tree_steps(root, stages)?;
    let admitted = u64::try_from(bound).map_err(|_| StageTreeUnavailable::UnrepresentableBound)?;
    let receipt = budget
        .try_reserve(admitted, protected_minimum)
        .map_err(|error| match error {
            WorkError::ArithmeticOverflow => StageTreeUnavailable::UnrepresentableBound,
            WorkError::Capacity("process result replay bytes") => {
                StageTreeUnavailable::ProcessReplayCapacity
            }
            WorkError::Capacity(_) => StageTreeUnavailable::InsufficientCapacity,
            _ => StageTreeUnavailable::OriginalWindowUnavailable,
        })?;
    let mut output =
        BoundedJsonBytes::new(bound).map_err(|_| StageTreeUnavailable::InvalidEncoding)?;
    for step in steps {
        match step {
            StageTreeStep::Open {
                stage,
                follows_sibling,
            } => {
                if follows_sibling {
                    output
                        .write_all(b",")
                        .map_err(|_| StageTreeUnavailable::InvalidEncoding)?;
                }
                output
                    .begin_object(stages[stage].fields())
                    .map_err(|_| StageTreeUnavailable::InvalidEncoding)?;
                output
                    .write_all(b",\"subStages\":[")
                    .map_err(|_| StageTreeUnavailable::InvalidEncoding)?;
            }
            StageTreeStep::Close => {
                output
                    .write_all(b"]}")
                    .map_err(|_| StageTreeUnavailable::InvalidEncoding)?;
            }
        }
    }
    Ok(Bytes::from_owner(RetainedBytes {
        bytes: output.finish(),
        _receipt: receipt,
    }))
}

struct RetainedBytes<B, R> {
    bytes: B,
    // Drop the actual backing before the reservation.
    _receipt: R,
}

impl<B: AsRef<[u8]>, R> AsRef<[u8]> for RetainedBytes<B, R> {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ResultSourceBacking {
    RootSegments,
    Local { retained_bytes: u64 },
}

impl ResultSourceBacking {
    pub(crate) fn retained_bytes(self) -> u64 {
        match self {
            Self::RootSegments => (2 * RootProfileV1::SEGMENT_BYTES) as u64,
            Self::Local { retained_bytes } => retained_bytes,
        }
    }
}

pub(crate) struct PagePipeline {
    buffer: BytesMut,
    row_backing: Option<Arc<ResultPayloadBytes>>,
    _source_and_framing: ResultPayloadBytes,
    complete_bytes: usize,
    complete_rows: usize,
    row_remaining: usize,
    pending_row_bytes: usize,
    cut_at_completed_rows: bool,
    limit: usize,
    pub(crate) window: ResultWindowAlias,
}
impl PagePipeline {
    pub(crate) fn new(
        window: ResultWindowAlias,
        columns_bytes: usize,
        source: ResultSourceBacking,
    ) -> Result<Self, String> {
        let source_bytes = usize::try_from(source.retained_bytes()).map_err(|e| e.to_string())?;
        let reserved = source_bytes
            .checked_add(columns_bytes)
            .and_then(|bytes| bytes.checked_add(PIPELINE_ENVELOPE_HEADROOM as usize))
            .ok_or("page source backing overflows")?;
        let available = window
            .payload_capacity_bytes()
            .checked_sub(window.retained_payload_bytes())
            .ok_or("result backing exceeds its original window")?;
        let total = usize::try_from(available).map_err(|e| e.to_string())?;
        let limit = total
            .checked_sub(reserved)
            .filter(|p| *p > 0)
            .ok_or("the original result window cannot hold a Trino page")?;
        window
            .check_backing_total(total as u64)
            .map_err(|e| e.to_string())?;
        // Leave the same two fixed envelope slots and source bounds funded
        // before rows grow or an optional tree is offered.
        let source_and_framing = window
            .reserve_payload_bytes_with_headroom(reserved as u64, 1)
            .map_err(|e| e.to_string())?;
        Ok(Self {
            buffer: BytesMut::new(),
            row_backing: None,
            _source_and_framing: source_and_framing,
            complete_bytes: 0,
            complete_rows: 0,
            row_remaining: 0,
            pending_row_bytes: 0,
            cut_at_completed_rows: false,
            limit,
            window,
        })
    }
    pub(crate) fn ready(&self) -> bool {
        self.cut_at_completed_rows || self.complete_bytes >= PAGE_TARGET
    }
    #[cfg(test)]
    pub(crate) fn has_rows(&self) -> bool {
        self.complete_rows != 0
    }
    pub(crate) fn at_row_boundary(&self) -> bool {
        self.row_remaining == 0
    }
    /// Reclaim only after every replay/body alias actually exits. Never grow a shared backing.
    pub(crate) fn reclaim(&mut self) -> bool {
        self.buffer
            .try_reclaim(self.row_capacity() - self.buffer.len())
    }

    fn row_capacity(&self) -> usize {
        self.row_backing
            .as_ref()
            .map_or(0, |receipt| receipt.bytes() as usize)
    }

    pub(crate) fn stage_tree_headroom(&self) -> u64 {
        self.pending_row_bytes as u64
    }

    pub(crate) fn prepare_row(&mut self, starts_row: Option<usize>) -> Result<bool, String> {
        if starts_row.is_some() && self.row_remaining != 0 {
            return Err("new row starts inside a previous row".into());
        }
        if !self.reclaim() {
            if self.buffer.is_empty() {
                self.pending_row_bytes =
                    starts_row.unwrap_or(0).saturating_sub(self.row_capacity());
            }
            return Ok(false);
        }
        let Some(bytes) = starts_row else {
            return Ok(true);
        };
        let required = self
            .buffer
            .len()
            .checked_add(usize::from(!self.buffer.is_empty()))
            .and_then(|prefix| prefix.checked_add(bytes))
            .ok_or("Trino row length overflows")?;
        if required <= self.row_capacity() {
            self.pending_row_bytes = 0;
            return Ok(true);
        }
        if !self.buffer.is_empty() {
            // Retain the existing page and wait for the successor token and
            // actual response exit before offering a larger row backing.
            self.cut_at_completed_rows = true;
            return Ok(false);
        }
        if bytes > self.limit {
            return Err("Trino row exceeds the original result window".into());
        }
        self.pending_row_bytes = bytes;
        self.buffer = BytesMut::new();
        self.row_backing.take();
        let available = self
            .window
            .payload_capacity_bytes()
            .saturating_sub(self.window.retained_payload_bytes());
        let desired = (PAGE_TARGET.max(bytes).min(self.limit) as u64).min(available);
        if desired < bytes as u64 {
            return Ok(false);
        }
        let receipt = match self.window.reserve_payload_bytes(desired) {
            Ok(receipt) => receipt,
            Err(WorkError::Capacity(_)) => return Ok(false),
            Err(error) => return Err(error.to_string()),
        };
        let buffer = BytesMut::with_capacity(desired as usize);
        if buffer.capacity() != desired as usize {
            return Err("page allocation differs from its original reservation".into());
        }
        self.buffer = buffer;
        self.row_backing = Some(Arc::new(receipt));
        self.pending_row_bytes = 0;
        Ok(true)
    }
    pub(crate) fn append(&mut self, span: BorrowedPayloadSpan<'_>) -> Result<(), String> {
        if let Some(length) = span.starts_row {
            if self.row_remaining != 0 {
                return Err("new row starts inside a previous row".into());
            }
            let length = length.get() as usize;
            // A row must fit even when it is the only outstanding payload.
            if length > self.limit {
                return Err("Trino row exceeds the original result window".into());
            }
            let comma = usize::from(!self.buffer.is_empty());
            if self
                .buffer
                .len()
                .checked_add(comma + length)
                .is_none_or(|n| n > self.limit)
            {
                return Err("page pipeline needs acknowledgement before this row".into());
            }
            if self.buffer.len() + comma + length > self.buffer.capacity()
                && !self.prepare_row(Some(length))?
            {
                return Err("page pipeline needs acknowledgement before this row".into());
            }
            if comma != 0 {
                self.buffer.extend_from_slice(b",");
            }
            self.row_remaining = length;
        }
        if span.bytes.len() > self.row_remaining
            || self.buffer.len() + span.bytes.len() > self.buffer.capacity()
        {
            return Err("invalid bounded Trino row span".into());
        }
        self.buffer.extend_from_slice(span.bytes);
        self.row_remaining -= span.bytes.len();
        if span.completes_row {
            if self.row_remaining != 0 {
                return Err("row ended before its frozen length".into());
            }
            self.complete_bytes = self.buffer.len();
            self.complete_rows += 1;
        }
        Ok(())
    }
    pub(crate) fn row_limit(&self) -> usize {
        self.limit
    }
    /// Moving disjoint slices does not copy the page or the unfinished row.
    pub(crate) fn take_rows(&mut self) -> Option<(Bytes, usize)> {
        if self.complete_rows == 0 {
            return None;
        }
        let rows = self.buffer.split_to(self.complete_bytes).freeze();
        let count = self.complete_rows;
        self.complete_bytes = 0;
        self.complete_rows = 0;
        self.cut_at_completed_rows = false;
        if !self.buffer.is_empty() {
            self.buffer.advance(1);
        } // separator before the partial row
        Some((
            Bytes::from_owner(RetainedBytes {
                bytes: rows,
                _receipt: Arc::clone(
                    self.row_backing
                        .as_ref()
                        .expect("completed rows own their original backing"),
                ),
            }),
            count,
        ))
    }
}

#[cfg(test)]
mod tests;
