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

//! One ordinary SDK plan per scan. The RPC layer owns target-dependent
//! batching. This source only decides how many indivisible units to yield.
use crate::{
    access::Installation,
    domain::{PaimonColumn, PaimonReadView, PaimonSplit},
    file_io::sdk_error,
    recipe::invalid,
};
use futures::future::{BoxFuture, poll_fn};
use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorRequestContext,
    read_stack::{
        ConnectorSplit, ConnectorSplitBatch, DynamicFilterSnapshot, SplitSourceProfile,
        adapter::{TypedConnectorReadRuntime, TypedConnectorSplitSource},
    },
};
use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind as Kind};
use std::{
    sync::Arc,
    task::{Context, Poll},
};

type Batch = ConnectorSplitBatch<PaimonSplit>;
type Planning = BoxFuture<'static, Result<paimon::Plan, Error>>;

enum State {
    Pending(Planning),
    Ready(std::vec::IntoIter<PaimonSplit>),
    Finished,
    Closed,
}

pub struct Source {
    state: State,
    control: ConnectorRequestContext,
    id: [u8; 32],
    snapshot: Option<i64>,
    stats: Option<paimon::ScanStats>,
    profile: SplitSourceProfile,
    held: u64,
    peak: u64,
}

impl Source {
    pub fn open(
        install: Arc<Installation>,
        view: PaimonReadView,
        control: ConnectorRequestContext,
    ) -> Result<Self, Error> {
        control.original_operation_control().check_active()?;
        if !view.recipe.matches(install.handle()) || control.access_identity().is_none() {
            return Err(Error::new(
                Kind::PermissionDenied,
                "Paimon planning requires the authorized catalog",
            ));
        }
        view.columns()?;
        let id = view.id;
        let snapshot = view.snapshot_id();
        let request = control.clone();
        let plan = Box::pin(async move {
            let io = install.open(request, None)?;
            let table = view.table(&install, &io)?;
            let builder = view.builder(&table)?;
            let scan = builder.new_scan();
            let plan = scan.plan().await.map_err(sdk_error)?;
            for unit in plan.splits() {
                crate::read_layout::admit_split(unit)?;
            }
            Ok(plan)
        });
        Ok(Self::new(control, id, snapshot, plan))
    }

    fn new(
        control: ConnectorRequestContext,
        id: [u8; 32],
        snapshot: Option<i64>,
        plan: Planning,
    ) -> Self {
        Self {
            state: State::Pending(plan),
            control,
            id,
            snapshot,
            stats: None,
            profile: SplitSourceProfile::default(),
            held: 0,
            peak: 0,
        }
    }

    fn install(&mut self, plan: paimon::Plan) -> Result<(), Error> {
        if plan.snapshot_id() != self.snapshot
            && !(plan.snapshot_id().is_none() && plan.splits().is_empty())
        {
            return Err(invalid());
        }
        self.stats = Some(plan.stats().clone());
        let mut units = Vec::with_capacity(plan.splits().len());
        for split in plan.into_splits() {
            self.control.original_operation_control().check_active()?;
            if Some(split.snapshot_id()) != self.snapshot {
                return Err(invalid());
            }
            let split = PaimonSplit::freeze(self.id, split)?;
            self.held = self.held.saturating_add(split.retained_size_in_bytes());
            units.push(split);
        }
        self.peak = self.held;
        self.state = State::Ready(units.into_iter());
        Ok(())
    }

    pub fn held_split_bytes(&self) -> u64 {
        self.held
    }
    pub fn peak_split_bytes(&self) -> u64 {
        self.peak
    }
    pub fn sdk_manifest_count(&self) -> Option<usize> {
        self.stats
            .as_ref()
            .map(|s| s.base_manifest_files.saturating_add(s.delta_manifest_files))
    }
    pub fn finished(&self) -> bool {
        matches!(self.state, State::Finished)
    }
    pub fn stop(&mut self) {
        if !self.finished() {
            self.state = State::Closed;
        }
        self.held = 0;
    }
    pub async fn batch(&mut self, max: usize) -> Result<Batch, Error> {
        poll_fn(|cx| self.poll(cx, max)).await
    }

    fn poll(&mut self, cx: &mut Context<'_>, max: usize) -> Poll<Result<Batch, Error>> {
        let result = self.poll_inner(cx, max);
        if let Poll::Ready(Err(_)) = &result {
            self.stop();
        }
        result
    }

    fn poll_inner(&mut self, cx: &mut Context<'_>, max: usize) -> Poll<Result<Batch, Error>> {
        if self.finished() {
            return Poll::Ready(Ok(Batch::finished()));
        }
        if matches!(self.state, State::Closed) {
            return Poll::Ready(Err(Error::new(
                Kind::Cancelled,
                "Paimon split source is closed",
            )));
        }
        self.control.original_operation_control().check_active()?;
        if max == 0 {
            return Poll::Ready(Ok(Batch::empty()));
        }
        if let State::Pending(plan) = &mut self.state {
            let plan = std::task::ready!(plan.as_mut().poll(cx))?;
            self.install(plan)?;
        }
        let State::Ready(units) = &mut self.state else {
            return Poll::Ready(Err(invalid()));
        };
        let mut batch = Vec::with_capacity(max.min(units.len()));
        for item in units.by_ref().take(max) {
            let files = item.file_count() as u64;
            self.held = self.held.saturating_sub(item.retained_size_in_bytes());
            self.profile.files_considered = self.profile.files_considered.saturating_add(files);
            self.profile.files_expanded = self.profile.files_expanded.saturating_add(files);
            self.profile.splits_emitted = self.profile.splits_emitted.saturating_add(1);
            batch.push(item);
        }
        let last = units.len() == 0;
        if last {
            self.state = State::Finished;
        }
        Poll::Ready(Ok(Batch::new(batch, last)))
    }
}

impl<P: TypedConnectorReadRuntime<Split = PaimonSplit, Column = PaimonColumn>>
    TypedConnectorSplitSource<P> for Source
{
    fn profile_snapshot(&self) -> SplitSourceProfile {
        self.profile
    }
    fn next_batch(
        &mut self,
        max: usize,
        _: &DynamicFilterSnapshot<PaimonColumn>,
    ) -> Result<Batch, Error> {
        match self.poll(&mut Context::from_waker(std::task::Waker::noop()), max) {
            Poll::Ready(batch) => batch,
            Poll::Pending => Ok(Batch::empty()),
        }
    }
    fn poll_next_batch(
        &mut self,
        cx: &mut Context<'_>,
        max: usize,
        _: &DynamicFilterSnapshot<PaimonColumn>,
    ) -> Poll<Result<Batch, Error>> {
        self.poll(cx, max)
    }
    fn is_finished(&self) -> bool {
        self.finished()
    }
    fn close(&mut self) -> Result<(), Error> {
        self.stop();
        Ok(())
    }
}

#[cfg(test)]
mod tests;
