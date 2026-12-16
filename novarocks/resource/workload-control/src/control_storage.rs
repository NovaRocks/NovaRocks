// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Live cancellation nodes are keyed by the same never-reused WorkId as
//! their work. Observers retain their own Arc after the node is detached.
use crate::{
    WorkClass, WorkError, WorkId,
    cancellation::{Cancellation, DeadlineBinding},
};
use std::{collections::BTreeMap, sync::Arc};
use tokio::time::Instant;

pub(crate) type SlotId = WorkId;

#[derive(Default)]
pub(crate) struct CancellationStorage(BTreeMap<WorkId, Arc<Cancellation>>);
impl CancellationStorage {
    pub(crate) fn cell(&self, id: WorkId) -> &Arc<Cancellation> {
        &self.0[&id]
    }
    pub(crate) fn drained(&self) -> bool {
        self.0.is_empty()
    }
    fn insert(&mut self, id: WorkId, cell: Arc<Cancellation>) -> Result<WorkId, WorkError> {
        if let Some(reason) = cell.check_reason() {
            cell.detach();
            return Err(WorkError::Cancelled(reason));
        }
        assert!(self.0.insert(id, cell).is_none());
        Ok(id)
    }
    pub(crate) fn take_root(
        &mut self,
        _class: WorkClass,
        id: WorkId,
        deadline: DeadlineBinding,
    ) -> Result<WorkId, WorkError> {
        self.insert(id, Cancellation::root_with_deadline(deadline))
    }
    pub(crate) fn take_child(
        &mut self,
        parent: WorkId,
        _class: WorkClass,
        id: WorkId,
        deadline: Option<Instant>,
    ) -> Result<WorkId, WorkError> {
        let parent = self.cell(parent);
        if parent.deadline_is_deferred() {
            return Err(WorkError::NotReady);
        }
        let child = parent.child_with_sequence(deadline, id);
        self.insert(id, child)
    }
    pub(crate) fn retire(&mut self, id: WorkId) {
        self.0.remove(&id).expect("live cancellation node").detach();
    }
}
