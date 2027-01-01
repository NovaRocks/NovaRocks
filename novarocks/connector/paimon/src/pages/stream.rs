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

//! Each poll can advance only the current SDK stream. Dropping a pending
//! stream signals its own I/O token and relinquishes the reader reservation.
use crate::{
    access::Installation,
    domain::{PaimonColumn as Key, PaimonReadView as Table, PaimonSplit as Split},
    file_io::ManagedIo,
    read::Runtime,
    recipe::invalid,
    resources::{PaimonExecutionResources as Resources, PaimonRequestControl, ReaderBudget},
    restore,
};
use futures::{Stream, StreamExt, future::BoxFuture};
use novarocks_connector_api::connector::{
    ConnectorExecutionResources, ConnectorRequestContext, ConnectorResourceReservation,
    read_stack::{adapter::*, *},
};
use novarocks_connector_types::ConnectorError as Error;
use novarocks_fs::{FileRangeBinding, FileRangeScope};
use std::{
    pin::Pin,
    sync::{Arc, atomic::Ordering::Relaxed},
    task::{Context, Poll},
};

pub(crate) struct Factory(pub(crate) Arc<Installation>);
struct Provider {
    install: Arc<Installation>,
    ranges: FileRangeBinding,
    request: ConnectorRequestContext,
    resources: Resources,
}

impl TypedConnectorPageSourceProviderFactory<Runtime> for Factory {
    fn supports_parallel_table_scan(&self) -> bool {
        true
    }

    fn create_page_source_provider(
        &self,
        context: &ConnectorRequestContext,
        resources: ConnectorExecutionResources,
    ) -> Result<Arc<dyn TypedConnectorPageSourceProvider<Runtime>>, Error> {
        let binding = context.scan_binding().ok_or_else(invalid)?;
        let service = self.0.range_service().ok_or_else(invalid)?;
        let ranges = service.bind(
            FileRangeScope::from_connector(&binding.range_scope()),
            binding.observation().clone(),
            binding.delivery().clone(),
        );
        Ok(Arc::new(Provider {
            install: self.0.clone(),
            ranges,
            request: context.clone(),
            resources: Resources::new(PaimonRequestControl::from_request(context), resources),
        }))
    }
}

impl TypedConnectorPageSourceProvider<Runtime> for Provider {
    fn create_page_stream(
        &self,
        _: &ConnectorSession,
        t: &Table,
        _: Option<&()>,
        split: &Split,
        _: u64,
        keys: &[Assignment<Key>],
        _: &Arc<dyn DynamicFilter<Key>>,
        turn: &ConnectorTurn,
    ) -> Result<OwnedConnectorPageStream, Error> {
        self.resources.checkpoint()?;
        let bytes =
            size_of::<Pages>()
                .saturating_add(t.encoded.len().saturating_mul(2))
                .saturating_add(
                    t.recipe.schema.fields().len().saturating_mul(
                        size_of::<Key>() * 2 + size_of::<paimon::spec::DataField>(),
                    ),
                )
                .saturating_add(
                    split
                        .retained_size_in_bytes()
                        .try_into()
                        .unwrap_or(usize::MAX),
                );
        let state = self.resources.reserve_reader_state(bytes as u64)?;
        let columns = t.columns()?;
        let output = t.keys()?;
        if output.iter().ne(keys.iter().map(Assignment::column)) {
            return Err(invalid());
        }
        let budget = self.resources.reader_budget()?;
        let (stream, io) = restore::start(
            &self.install,
            self.request.clone(),
            self.ranges.clone(),
            &budget,
            t,
            split,
        )?;
        Ok(Box::pin(Pages {
            state,
            budget,
            io,
            stream,
            columns,
            output,
            resources: self.resources.clone(),
            turn: turn.clone(),
            wait: None,
            done: false,
            metrics: Default::default(),
        }))
    }
}

struct Pages {
    state: ConnectorResourceReservation,
    budget: ReaderBudget,
    io: ManagedIo,
    stream: restore::Batches,
    columns: Vec<Key>,
    output: Vec<Key>,
    resources: Resources,
    turn: ConnectorTurn,
    wait: Option<BoxFuture<'static, ()>>,
    done: bool,
    metrics: PageSourceMetrics,
}

impl Drop for Pages {
    fn drop(&mut self) {
        self.io.cancel();
    }
}

impl Pages {
    fn next_page(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<SourcePage, Error>>> {
        {
            self.resources.checkpoint()?;
            if self.wait.is_none() {
                self.wait = self.turn.cooperate().into_optional_wait();
            }
            if let Some(wait) = &mut self.wait {
                std::task::ready!(wait.as_mut().poll(cx));
                self.wait = None;
                self.resources.checkpoint()?;
            }
            let Some(batch) = std::task::ready!(self.stream.poll_next_unpin(cx)) else {
                return Poll::Ready(None);
            };
            let batch = batch?;
            if batch.num_rows() == 0 {
                // Yield even if a reader returns an arbitrary run of empty batches.
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let page = super::page(batch, &self.columns, &self.output, &self.resources)?;
            self.metrics.completed_positions = self
                .metrics
                .completed_positions
                .saturating_add(page.position_count() as u64);
            self.metrics.file.rows_decoded = self.metrics.completed_positions;
            self.metrics.file.batches_delivered += 1;
            Poll::Ready(Some(Ok(page)))
        }
    }
}

impl Stream for Pages {
    type Item = Result<SourcePage, Error>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        let result = self.next_page(cx);
        if matches!(result, Poll::Ready(None | Some(Err(_)))) {
            self.done = true;
            self.io.cancel();
            self.stream = futures::stream::empty().boxed();
        }
        result
    }
}

impl ConnectorPageStream for Pages {
    fn metrics(&self) -> PageSourceMetrics {
        let mut m = self.metrics;
        let io = &self.io.delivered;
        m.completed_bytes = io.bytes.load(Relaxed);
        m.file.bytes_read = m.completed_bytes;
        m.file.read_requests = io.requests.load(Relaxed);
        m.file.io_time_ns = io.nanos.load(Relaxed);
        m
    }
    fn memory_usage_bytes(&self) -> u64 {
        self.state
            .bytes()
            .saturating_add(self.budget.held_bytes() as u64)
    }
    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), Error>> {
        drop(self);
        Box::pin(async { Ok(()) })
    }
}
