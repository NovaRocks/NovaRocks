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
use bytes::Bytes;
use novarocks_query_results::ResultError;
use novarocks_query_results::{ResultPayloadBytes, ResultReplayUsage, ResultWindowAlias};
use novarocks_result_types::{BorrowedPayloadSpan, RootProfileV1};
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

/// The original observation follows the encoded tree and its slices.
pub(crate) fn try_stage_tree<S: StageTreeNode>(
    root: usize,
    stages: &[S],
    usage: &ResultReplayUsage,
) -> Result<Bytes, StageTreeUnavailable> {
    let (steps, bound) = stage_tree_steps(root, stages)?;
    let admitted = u64::try_from(bound).map_err(|_| StageTreeUnavailable::UnrepresentableBound)?;
    let receipt = usage
        .track_stage_tree(admitted)
        .map_err(|_| StageTreeUnavailable::UnrepresentableBound)?;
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
    Ok(retain_bytes(bytes, receipt))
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

pub(crate) struct EnvelopeFunding {
    pub(crate) storage: BoundedJsonBytes,
    pub(crate) receipt: PublishedReceipt<ResultPayloadBytes>,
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

fn page_reserve_error(error: ResultError) -> PageAppendError {
    match error {
        ResultError::ArithmeticOverflow => PageAppendError::Capacity,
        _ => PageAppendError::Invalid("Trino page has lost its original result window".into()),
    }
}

/// Local cursors and remote segments both supply validated spans of
/// complete encoded rows. Only the current row may cross a segment boundary.
pub(crate) struct PagePipeline {
    buffer: Vec<u8>,
    row_backing: Option<ResultPayloadBytes>,
    data_envelope: Option<(BoundedJsonBytes, ResultPayloadBytes)>,
    complete_rows: usize,
    row_remaining: usize,
    #[cfg(test)]
    pub(crate) deny_row_allocation: bool,
    publish_prefix: bool,
    pub(crate) window: ResultWindowAlias,
    published: Arc<PublishedPages>,
}
impl PagePipeline {
    pub(crate) fn new(window: ResultWindowAlias, progress: Arc<Notify>) -> Self {
        Self {
            buffer: Vec::new(),
            row_backing: None,
            data_envelope: None,
            complete_rows: 0,
            row_remaining: 0,
            #[cfg(test)]
            deny_row_allocation: false,
            publish_prefix: false,
            window,
            published: Arc::new(PublishedPages {
                held: AtomicU64::new(0),
                progress,
            }),
        }
    }
    pub(crate) fn can_append(&self, retained: bool) -> bool {
        !self.at_row_boundary()
            || (!retained && !self.ready() && self.published.held.load(Ordering::Acquire) == 0)
    }

    pub(crate) fn ready(&self) -> bool {
        self.at_row_boundary() && (self.publish_prefix || self.buffer.len() >= PAGE_TARGET)
    }

    pub(crate) fn has_rows(&self) -> bool {
        self.complete_rows != 0
    }

    pub(crate) fn at_row_boundary(&self) -> bool {
        self.row_remaining == 0
    }

    fn reserve_row(&mut self, required: usize) -> Result<(), PageAppendError> {
        #[cfg(test)]
        if self.deny_row_allocation {
            return Err(PageAppendError::Allocation);
        }
        if self.data_envelope.is_none() {
            let receipt = self
                .window
                .track_payload_bytes(PAGE_ENVELOPE_RESERVE_BYTES as u64)
                .map_err(page_reserve_error)?;
            let storage = BoundedJsonBytes::new(PAGE_ENVELOPE_RESERVE_BYTES)
                .map_err(|_| PageAppendError::Allocation)?;
            self.data_envelope = Some((storage, receipt));
        }
        if self.buffer.capacity() >= required {
            return Ok(());
        }
        let requested = self
            .buffer
            .capacity()
            .saturating_mul(2)
            .min(PAGE_TARGET)
            .max(required);
        let mut replacement = Vec::new();
        replacement
            .try_reserve_exact(requested)
            .map_err(|_| PageAppendError::Allocation)?;
        let receipt = self
            .window
            .track_payload_bytes(replacement.capacity() as u64)
            .map_err(page_reserve_error)?;
        replacement.extend_from_slice(&self.buffer);
        drop(std::mem::replace(&mut self.buffer, replacement));
        self.row_backing = Some(receipt);
        Ok(())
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
            if length > RootProfileV1::ROW_PAYLOAD_BYTES as usize {
                return Err(PageAppendError::Capacity);
            }
            if self.published.held.load(Ordering::Acquire) != 0 {
                return Ok(AppendOutcome::WaitForPublished);
            }
            if self.complete_rows != 0 && (required > PAGE_TARGET || !span.completes_row) {
                self.publish_prefix = true;
                return Ok(AppendOutcome::PublishPrefix);
            }
            self.reserve_row(required)?;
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
            envelope: EnvelopeFunding {
                storage,
                receipt: self.published.hold(envelope.bytes(), envelope),
            },
        })
    }
}

#[cfg(test)]
mod tests;
