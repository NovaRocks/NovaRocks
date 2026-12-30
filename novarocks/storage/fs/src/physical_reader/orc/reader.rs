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

use std::{sync::Arc, time::Instant};

use arrow::{
    array::UInt64Array,
    datatypes::SchemaRef,
    record_batch::{RecordBatch, RecordBatchOptions},
};

use super::{
    OrcFooterRead, ReaderMetrics, corrupt, cursor::Cursor, decode::Decoder, projection::Layout,
    statistics::Pruning, streams,
};
use crate::{FileBatch, FileError, FileErrorKind, FileMetricsSnapshot, FileProjection, FileResult};

pub(crate) struct Reader {
    metrics: Arc<ReaderMetrics>,
    state: Option<State>,
}

struct State {
    file: OrcFooterRead,
    layout: Layout,
    cursor: Cursor,
    pruning: Pruning,
    positions: bool,
    current: Option<Current>,
}

struct Current {
    decoder: Option<Decoder>,
    next_row: u64,
    remaining: usize,
}

impl Reader {
    pub(crate) fn open(
        mut file: OrcFooterRead,
        projection: FileProjection,
        positions: bool,
        predicates: &[crate::OrcRootPredicate],
    ) -> FileResult<Self> {
        file.request.context.check_active()?;
        let layout = Layout::bind(&file, projection)?;
        let cursor = Cursor::new(file.request.range, file.file_size(), &file.facts.stripes)?;
        let pruning = file.take_pruning(predicates)?;
        Ok(Self {
            metrics: Arc::clone(&file.metrics),
            state: Some(State {
                file,
                layout,
                cursor,
                pruning,
                positions,
                current: None,
            }),
        })
    }

    pub(crate) async fn next_batch(&mut self) -> FileResult<Option<FileBatch>> {
        // A failed or dropped poll must never resume a partly consumed decoder.
        let Some(mut state) = self.state.take() else {
            return Ok(None);
        };
        let batch = state.next().await?;
        if batch.is_some() {
            self.metrics.record_delivery();
            self.state = Some(state);
        }
        Ok(batch)
    }

    pub(crate) fn close(&mut self) {
        self.state = None;
    }

    pub(crate) fn metrics_snapshot(&self) -> FileMetricsSnapshot {
        self.metrics.snapshot()
    }

    pub(crate) fn reader_batch_rows(&self) -> Option<usize> {
        self.state.as_ref().map(State::batch_rows)
    }

    pub(crate) fn schema(&self) -> Option<&SchemaRef> {
        self.state.as_ref().map(|state| &state.layout.decoded)
    }
}

impl State {
    fn batch_rows(&self) -> usize {
        self.current
            .as_ref()
            .and_then(|s| s.decoder.as_ref())
            .map_or(
                self.file.request.sizing.max_read_rows.get(),
                Decoder::batch_rows,
            )
    }

    async fn next(&mut self) -> FileResult<Option<FileBatch>> {
        let file = &self.file;
        let context = &file.request.context;
        context.cooperate().await?;
        while self.current.is_none() {
            let Some(index) = self.cursor.next() else {
                return Ok(None);
            };
            let stripe = &file.facts.stripes[index];
            file.metrics.record_orc_stripe_considered();
            if self.pruning.should_skip(stripe)? {
                file.metrics.record_orc_stripe_pruned();
                context.cooperate().await?;
                continue;
            }
            let remaining = usize::try_from(stripe.row_count)
                .map_err(|_| corrupt("ORC stripe row count exceeds platform capacity"))?;
            let decoder = if self.layout.slots.is_empty() {
                None
            } else {
                let opened = streams::open(file, &self.layout.roots, stripe).await?;
                file.metrics.record_orc_stripe_opened();
                context.check_active()?;
                Some(Decoder::new(
                    &opened,
                    &self.layout.decoded,
                    file.request.sizing,
                    file.facts.calendar,
                )?)
            };
            self.current = Some(Current {
                decoder,
                next_row: stripe.first_row,
                remaining,
            });
            context.cooperate().await?;
        }

        let limit = self.batch_rows();
        let current = self.current.as_mut().expect("opened stripe");
        let count = limit.min(current.remaining);
        let end = current
            .next_row
            .checked_add(count as u64)
            .ok_or_else(|| corrupt("ORC row position overflow"))?;
        let columns = if let Some(decoder) = &mut current.decoder {
            let start = Instant::now();
            let arrays = decoder.next(count)?;
            file.metrics
                .record_decode(count, start.elapsed().as_nanos());
            self.layout
                .slots
                .iter()
                .map(|&slot| Arc::clone(&arrays[slot]))
                .collect()
        } else {
            Vec::new()
        };
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&self.layout.output),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(count)),
        )
        .map_err(|e| {
            FileError::with_source(FileErrorKind::Corrupt, "invalid ORC record batch", e)
        })?;
        let physical_row_positions = self
            .positions
            .then(|| UInt64Array::from_iter_values(current.next_row..end));
        context.check_active()?;
        current.next_row = end;
        current.remaining -= count;
        if current.remaining == 0 {
            self.current = None;
        }
        Ok(Some(FileBatch {
            batch,
            physical_row_positions,
        }))
    }
}
