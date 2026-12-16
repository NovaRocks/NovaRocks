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

//! Whole-row page admission with backing shared by replay and response bodies.
use crate::json_bytes::BoundedJsonBytes;
use bytes::{Buf, Bytes, BytesMut};
use novarocks_result_types::{BorrowedPayloadSpan, RootProfileV1};
use novarocks_workload_control::{
    ResultPayloadBytes, ResultReplayBudget, ResultWindowAlias, WorkError,
};
use serde::Serialize;
use std::{
    collections::HashSet,
    io::Write,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::Notify;

pub(crate) const PAGE_TARGET: usize = 1024 * 1024;
pub(crate) const PAGE_ENVELOPE_METADATA_BYTES: usize = crate::diagnostics::MAX_METADATA_JSON_BYTES;
pub(crate) const PAGE_ENVELOPE_RESERVE_BYTES: usize =
    crate::diagnostics::MAX_MESSAGE_JSON_BYTES + PAGE_ENVELOPE_METADATA_BYTES;
#[cfg(test)]
pub(crate) const PIPELINE_ENVELOPE_HEADROOM: u64 = (2 * PAGE_ENVELOPE_RESERVE_BYTES) as u64;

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
    published: Option<&Arc<PublishedPages>>,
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
    let bytes = output.finish();
    Ok(match published {
        Some(published) => retain_bytes(bytes, published.hold(admitted, receipt)),
        None => retain_bytes(bytes, receipt),
    })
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

pub(crate) fn retain_bytes<B: AsRef<[u8]> + Send + 'static, R: Send + 'static>(
    bytes: B,
    receipt: R,
) -> Bytes {
    Bytes::from_owner(RetainedBytes {
        bytes,
        _receipt: receipt,
    })
}

#[derive(Clone, Copy)]
pub(crate) enum ResultSourceBacking {
    RootSegments,
    Local,
}

/// Counts only the bytes belonging to original, already published buffers.
/// A final replay or DATA alias releases each original receipt before waking
/// a producer parked for that space.
pub(crate) struct PublishedPages {
    held: AtomicU64,
    progress: Arc<Notify>,
}

impl PublishedPages {
    fn hold<R>(self: &Arc<Self>, bytes: u64, receipt: R) -> PublishedReceipt<R> {
        self.held.fetch_add(bytes, Ordering::AcqRel);
        PublishedReceipt {
            receipt: Some(receipt),
            bytes,
            pages: Arc::clone(self),
        }
    }
}

pub(crate) struct PublishedReceipt<R> {
    receipt: Option<R>,
    bytes: u64,
    pages: Arc<PublishedPages>,
}

impl<R> Drop for PublishedReceipt<R> {
    fn drop(&mut self) {
        drop(self.receipt.take());
        self.pages.held.fetch_sub(self.bytes, Ordering::AcqRel);
        self.pages.progress.notify_waiters();
    }
}

pub(crate) struct DataPage {
    pub(crate) rows: Bytes,
    pub(crate) envelope: EnvelopeFunding,
}

#[expect(
    clippy::large_enum_variant,
    reason = "the Local envelope moves its original receipt and buffer inline into the published page"
)]
pub(crate) enum EnvelopeFunding {
    Root(Arc<ResultPayloadBytes>),
    Local {
        storage: BoundedJsonBytes,
        receipt: PublishedReceipt<ResultPayloadBytes>,
    },
}

#[derive(Debug)]
pub(crate) enum PageAppendError {
    Capacity,
    Allocation,
    Invalid(String),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AppendOutcome {
    Appended,
    PublishPrefix,
    WaitForPublished,
}

fn page_reserve_error(error: WorkError) -> PageAppendError {
    match error {
        WorkError::Capacity(_) | WorkError::ArithmeticOverflow => PageAppendError::Capacity,
        _ => PageAppendError::Invalid("Trino page has lost its original result window".into()),
    }
}

struct LocalPages {
    envelope_bytes: u64,
    buffer: Vec<u8>,
    row_backing: Option<ResultPayloadBytes>,
    data_envelope: Option<(BoundedJsonBytes, ResultPayloadBytes)>,
    complete_rows: usize,
    row_remaining: usize,
    pending_row_bytes: u64,
    publish_prefix: bool,
    window: ResultWindowAlias,
    published: Arc<PublishedPages>,
}

impl LocalPages {
    fn new(window: ResultWindowAlias, published: Arc<PublishedPages>, envelope_bytes: u64) -> Self {
        Self {
            envelope_bytes,
            buffer: Vec::new(),
            row_backing: None,
            data_envelope: None,
            complete_rows: 0,
            row_remaining: 0,
            pending_row_bytes: 0,
            publish_prefix: false,
            window,
            published,
        }
    }

    pub(crate) fn ready(&self) -> bool {
        self.at_row_boundary() && (self.publish_prefix || self.buffer.len() >= PAGE_TARGET)
    }

    #[cfg(test)]
    pub(crate) fn has_rows(&self) -> bool {
        self.complete_rows != 0
    }

    pub(crate) fn at_row_boundary(&self) -> bool {
        self.row_remaining == 0
    }

    pub(crate) fn stage_tree_headroom(&self) -> u64 {
        // A tree already emitted may hold its receipt until the actual last
        // body alias exits. Do not let a new tree consume a known next row.
        self.pending_row_bytes.saturating_add(self.envelope_bytes)
    }

    fn reserve_row(&mut self, required: usize) -> Result<(), PageAppendError> {
        if required <= self.buffer.capacity() {
            return Ok(());
        }
        let old_capacity = self.buffer.capacity();
        if self.buffer.is_empty() {
            drop(std::mem::take(&mut self.buffer));
            drop(self.row_backing.take());
        }
        let control_headroom = self.envelope_bytes;
        let envelope = if self.data_envelope.is_none() {
            let receipt = self
                .window
                .reserve_payload_bytes_with_headroom(self.envelope_bytes, control_headroom)
                .map_err(page_reserve_error)?;
            Some(receipt)
        } else {
            None
        };
        let preferred = old_capacity
            .saturating_mul(2)
            .min(PAGE_TARGET)
            .max(required);
        let reserve = |bytes| {
            self.window
                .reserve_payload_bytes_with_headroom(bytes as u64, control_headroom)
        };
        let (requested, receipt) = match reserve(preferred) {
            Ok(receipt) => (preferred, receipt),
            Err(WorkError::Capacity(_)) if preferred != required => {
                (required, reserve(required).map_err(page_reserve_error)?)
            }
            Err(error) => return Err(page_reserve_error(error)),
        };
        let envelope = envelope
            .map(|receipt| {
                BoundedJsonBytes::new(PAGE_ENVELOPE_RESERVE_BYTES)
                    .map(|storage| (storage, receipt))
                    .map_err(|_| PageAppendError::Allocation)
            })
            .transpose()?;
        let mut replacement = Vec::new();
        replacement
            .try_reserve_exact(requested)
            .map_err(|_| PageAppendError::Allocation)?;
        if replacement.capacity() != requested {
            return Err(PageAppendError::Invalid(
                "Trino page allocation changed its funded extent".into(),
            ));
        }
        replacement.extend_from_slice(&self.buffer);
        drop(std::mem::replace(&mut self.buffer, replacement));
        drop(self.row_backing.replace(receipt));
        if envelope.is_some() {
            self.data_envelope = envelope;
        }
        Ok(())
    }

    fn can_fit_with_published_exit(&self, required: u64) -> bool {
        let published = self.published.held.load(Ordering::Acquire);
        let permanent = self
            .window
            .retained_payload_bytes()
            .saturating_sub(published);
        published != 0
            && permanent
                .checked_add(required)
                .and_then(|bytes| bytes.checked_add(self.envelope_bytes))
                .is_some_and(|bytes| bytes <= self.window.payload_capacity_bytes())
    }

    pub(crate) fn append(
        &mut self,
        span: BorrowedPayloadSpan<'_>,
    ) -> Result<AppendOutcome, PageAppendError> {
        if let Some(length) = span.starts_row {
            if self.row_remaining != 0 {
                return Err(PageAppendError::Invalid(
                    "new row starts inside a previous row".into(),
                ));
            }
            let length = length.get() as usize;
            let comma = usize::from(!self.buffer.is_empty());
            let required = self
                .buffer
                .len()
                .checked_add(comma)
                .and_then(|prefix| prefix.checked_add(length))
                .ok_or(PageAppendError::Capacity)?;
            match self.reserve_row(required) {
                Ok(()) => self.pending_row_bytes = 0,
                Err(PageAppendError::Capacity) if self.complete_rows != 0 => {
                    self.pending_row_bytes = (length as u64)
                        .checked_add(self.envelope_bytes)
                        .ok_or(PageAppendError::Capacity)?;
                    self.publish_prefix = true;
                    return Ok(AppendOutcome::PublishPrefix);
                }
                Err(PageAppendError::Capacity) => {
                    let envelope = if self.data_envelope.is_some() {
                        0
                    } else {
                        self.envelope_bytes
                    };
                    self.pending_row_bytes = (length as u64)
                        .checked_add(envelope)
                        .ok_or(PageAppendError::Capacity)?;
                    if self.can_fit_with_published_exit(self.pending_row_bytes) {
                        return Ok(AppendOutcome::WaitForPublished);
                    }
                    // A release may race the failed request and have already
                    // returned the envelope or row backing before observation.
                    self.reserve_row(required)?;
                    self.pending_row_bytes = 0;
                }
                Err(error) => return Err(error),
            }
            if comma != 0 {
                self.buffer.push(b',');
            }
            self.row_remaining = length;
        } else if self.row_remaining == 0 {
            return Err(PageAppendError::Invalid(
                "Trino row continuation has no admitted row".into(),
            ));
        }
        if span.bytes.len() > self.row_remaining
            || self
                .buffer
                .len()
                .checked_add(span.bytes.len())
                .is_none_or(|bytes| bytes > self.buffer.capacity())
        {
            return Err(PageAppendError::Invalid(
                "invalid bounded Trino row span".into(),
            ));
        }
        self.buffer.extend_from_slice(span.bytes);
        self.row_remaining -= span.bytes.len();
        if span.completes_row {
            if self.row_remaining != 0 {
                return Err(PageAppendError::Invalid(
                    "row ended before its frozen length".into(),
                ));
            }
            self.complete_rows += 1;
        }
        Ok(AppendOutcome::Appended)
    }

    pub(crate) fn take_rows(&mut self) -> Option<DataPage> {
        if self.complete_rows == 0 || !self.at_row_boundary() {
            return None;
        }
        let data = self
            .row_backing
            .take()
            .expect("published rows own their original backing");
        let (storage, envelope) = self
            .data_envelope
            .take()
            .expect("published rows own their original envelope");
        self.complete_rows = 0;
        self.publish_prefix = false;
        Some(DataPage {
            rows: retain_bytes(
                std::mem::take(&mut self.buffer),
                self.published.hold(data.bytes(), data),
            ),
            envelope: EnvelopeFunding::Local {
                storage,
                receipt: self.published.hold(envelope.bytes(), envelope),
            },
        })
    }
}

struct RootPages {
    buffer: BytesMut,
    row_backing: Option<Arc<ResultPayloadBytes>>,
    source_and_framing: Arc<ResultPayloadBytes>,
    complete_bytes: usize,
    complete_rows: usize,
    row_remaining: usize,
    pending_row_bytes: usize,
    cut_at_completed_rows: bool,
    limit: usize,
    window: ResultWindowAlias,
}
impl RootPages {
    fn new(window: ResultWindowAlias, envelope_bytes: u64) -> Result<Self, String> {
        let reserved = usize::try_from(envelope_bytes)
            .ok()
            .and_then(|bytes| bytes.checked_mul(2))
            .and_then(|bytes| bytes.checked_add(2 * RootProfileV1::SEGMENT_BYTES))
            .ok_or("the original result window cannot hold the page envelope")?;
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
        // Keep both URI-bearing envelope slots and source bounds funded
        // before rows grow or an optional tree is offered.
        let source_and_framing = window
            .reserve_payload_bytes_with_headroom(reserved as u64, 1)
            .map_err(|e| e.to_string())?;
        Ok(Self {
            buffer: BytesMut::new(),
            row_backing: None,
            source_and_framing: Arc::new(source_and_framing),
            complete_bytes: 0,
            complete_rows: 0,
            row_remaining: 0,
            pending_row_bytes: 0,
            cut_at_completed_rows: false,
            limit,
            window,
        })
    }
    fn ready(&self) -> bool {
        self.cut_at_completed_rows || self.complete_bytes >= PAGE_TARGET
    }
    #[cfg(test)]
    fn has_rows(&self) -> bool {
        self.complete_rows != 0
    }
    fn at_row_boundary(&self) -> bool {
        self.row_remaining == 0
    }
    /// Reclaim only after every replay/body alias actually exits. Never grow a shared backing.
    fn reclaim(&mut self) -> bool {
        self.buffer
            .try_reclaim(self.row_capacity() - self.buffer.len())
    }

    fn row_capacity(&self) -> usize {
        self.row_backing
            .as_ref()
            .map_or(0, |receipt| receipt.bytes() as usize)
    }

    fn stage_tree_headroom(&self) -> u64 {
        self.pending_row_bytes as u64
    }

    fn prepare_row(&mut self, starts_row: Option<usize>) -> Result<bool, String> {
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
    fn append(&mut self, span: BorrowedPayloadSpan<'_>) -> Result<(), String> {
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
    fn row_limit(&self) -> usize {
        self.limit
    }
    /// Moving disjoint slices does not copy the page or the unfinished row.
    fn take_rows(&mut self, published: &Arc<PublishedPages>) -> Option<DataPage> {
        if self.complete_rows == 0 {
            return None;
        }
        let rows = self.buffer.split_to(self.complete_bytes).freeze();
        self.complete_bytes = 0;
        self.complete_rows = 0;
        self.cut_at_completed_rows = false;
        if !self.buffer.is_empty() {
            self.buffer.advance(1);
        } // separator before the partial row
        let row_backing = Arc::clone(
            self.row_backing
                .as_ref()
                .expect("completed rows own their backing"),
        );
        Some(DataPage {
            // The buffer stays owned by the original Root pipeline. The
            // immutable slice only wakes the producer when its own aliases exit.
            rows: retain_bytes(rows, published.hold(0, row_backing)),
            envelope: EnvelopeFunding::Root(Arc::clone(&self.source_and_framing)),
        })
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "the Local pager keeps its original receipts inline for each statement without an extra delivery allocation"
)]
enum PageSource {
    Root(RootPages),
    Local(LocalPages),
}

pub(crate) struct PagePipeline {
    source: PageSource,
    pub(crate) window: ResultWindowAlias,
    pub(crate) published: Arc<PublishedPages>,
}

impl PagePipeline {
    pub(crate) fn new(
        window: ResultWindowAlias,
        source: ResultSourceBacking,
        progress: Arc<Notify>,
        envelope_bytes: u64,
    ) -> Result<Self, String> {
        let published = Arc::new(PublishedPages {
            held: AtomicU64::new(0),
            progress,
        });
        let source = match source {
            ResultSourceBacking::RootSegments => {
                PageSource::Root(RootPages::new(window.clone(), envelope_bytes)?)
            }
            ResultSourceBacking::Local => PageSource::Local(LocalPages::new(
                window.clone(),
                Arc::clone(&published),
                envelope_bytes,
            )),
        };
        Ok(Self {
            source,
            window,
            published,
        })
    }

    pub(crate) fn ready(&self) -> bool {
        match &self.source {
            PageSource::Root(pages) => pages.ready(),
            PageSource::Local(pages) => pages.ready(),
        }
    }

    #[cfg(test)]
    pub(crate) fn has_rows(&self) -> bool {
        match &self.source {
            PageSource::Root(pages) => pages.has_rows(),
            PageSource::Local(pages) => pages.has_rows(),
        }
    }

    pub(crate) fn at_row_boundary(&self) -> bool {
        match &self.source {
            PageSource::Root(pages) => pages.at_row_boundary(),
            PageSource::Local(pages) => pages.at_row_boundary(),
        }
    }

    pub(crate) fn can_append(&self, retained: bool) -> bool {
        matches!(self.source, PageSource::Local(_)) && !self.at_row_boundary()
            || !retained && !self.ready()
    }

    pub(crate) fn stage_tree_headroom(&self) -> u64 {
        match &self.source {
            PageSource::Root(pages) => pages.stage_tree_headroom(),
            PageSource::Local(pages) => pages.stage_tree_headroom(),
        }
    }

    pub(crate) fn append(
        &mut self,
        span: BorrowedPayloadSpan<'_>,
    ) -> Result<AppendOutcome, PageAppendError> {
        match &mut self.source {
            PageSource::Root(pages) => {
                let row = span.starts_row.map(|length| length.get() as usize);
                if row.is_some_and(|length| length > pages.row_limit()) {
                    return Err(PageAppendError::Capacity);
                }
                if !pages.prepare_row(row).map_err(PageAppendError::Invalid)? {
                    return Ok(if pages.ready() {
                        AppendOutcome::PublishPrefix
                    } else {
                        AppendOutcome::WaitForPublished
                    });
                }
                pages.append(span).map_err(PageAppendError::Invalid)?;
                Ok(AppendOutcome::Appended)
            }
            PageSource::Local(pages) => pages.append(span),
        }
    }

    pub(crate) fn take_rows(&mut self) -> Option<DataPage> {
        match &mut self.source {
            PageSource::Root(pages) => pages.take_rows(&self.published),
            PageSource::Local(pages) => pages.take_rows(),
        }
    }
}

#[cfg(test)]
mod tests;
