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

//! The Task writer advertises a version before any read can select it.
//! A selected read pins precisely that version, including across replacement.

use super::message::{NodeMessage, Sender};
use crate::TaskDynamicFilterRead;
pub trait TaskDynamicFilterCommittedNotice: Send {
    fn committed(self: Box<Self>, task: TaskIdentity, version: DomainVersion);
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DynamicFilterSubmission {
    Pending,
    Sealed,
}
use novarocks_execution_types::{CodecOwnedContent, DomainVersion, TaskIdentity};
use novarocks_worker_decisions::creation::PayloadId;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};

struct Candidate {
    read: TaskDynamicFilterRead,
    notice: Option<Box<dyn TaskDynamicFilterCommittedNotice>>,
}

#[derive(Default)]
struct Pending {
    versions: BTreeMap<DomainVersion, Candidate>,
    last: Option<DomainVersion>,
    sealed: bool,
}

struct Publisher {
    task: TaskIdentity,
    sender: Arc<Sender>,
    pending: Arc<Mutex<Pending>>,
}

pub struct TaskDynamicFilterProducer(Arc<Publisher>);

#[derive(Clone)]
pub struct TaskDynamicFilterWriter(Weak<Publisher>);

impl TaskDynamicFilterProducer {
    pub(crate) fn new(task: TaskIdentity, sender: Arc<Sender>) -> (Self, TaskDynamicFilters) {
        let pending = Arc::<Mutex<Pending>>::default();
        let publisher = Self(Arc::new(Publisher {
            task,
            sender,
            pending: pending.clone(),
        }));
        (
            publisher,
            TaskDynamicFilters {
                task,
                pending,
                current: None,
            },
        )
    }

    pub fn identity(&self) -> TaskIdentity {
        self.0.task
    }

    pub fn writer(&self) -> TaskDynamicFilterWriter {
        TaskDynamicFilterWriter(Arc::downgrade(&self.0))
    }
}

impl TaskDynamicFilterWriter {
    pub fn identity(&self) -> Option<TaskIdentity> {
        self.0.upgrade().map(|publisher| publisher.task)
    }

    pub fn submit(
        &self,
        version: DomainVersion,
        domains: u32,
        payload: Arc<dyn CodecOwnedContent>,
        notice: Option<Box<dyn TaskDynamicFilterCommittedNotice>>,
    ) -> DynamicFilterSubmission {
        let Some(publisher) = self.0.upgrade() else {
            return DynamicFilterSubmission::Sealed;
        };
        let candidate = Candidate {
            read: TaskDynamicFilterRead::new(version, payload),
            notice,
        };
        let mut pending = publisher.pending.lock().expect("dynamic filter publisher");
        if pending.sealed || pending.last.is_some_and(|last| last >= version) {
            return DynamicFilterSubmission::Sealed;
        }
        // Serialize competing producers through the enqueue. A later version
        // must never enter the node queue ahead of one it supersedes.
        if publisher
            .sender
            .send(NodeMessage::FilterPublished {
                task: publisher.task,
                version,
                domain_count: domains,
            })
            .is_err()
        {
            pending.sealed = true;
            return DynamicFilterSubmission::Sealed;
        }
        pending.last = Some(version);
        pending.versions.insert(version, candidate);
        DynamicFilterSubmission::Pending
    }
}

/// Owned by the node writer. Retire this object on a cleanup job with any
/// candidates that reached the queue after the Task became terminal.
pub(crate) struct TaskDynamicFilters {
    task: TaskIdentity,
    pending: Arc<Mutex<Pending>>,
    current: Option<TaskDynamicFilterRead>,
}

impl TaskDynamicFilters {
    /// Status and read effects are applied in order, even when several filter
    /// advertisements and reads were decided in the same writer turn.
    pub fn commit(&mut self, version: DomainVersion) -> Option<FilterCommit> {
        if self
            .current
            .as_ref()
            .is_some_and(|current| current.version() == version)
        {
            return None;
        }
        let Candidate { read, notice } = self
            .pending
            .lock()
            .expect("dynamic filter publisher")
            .versions
            .remove(&version)
            .expect("advertised filter version");
        let previous = self.current.replace(read);
        Some(FilterCommit {
            task: self.task,
            version,
            previous,
            notice,
        })
    }

    /// A domain version is nonzero and unique within this Task. The decision
    /// core carries it as the payload identifier without inspecting the body.
    pub fn read(
        &self,
        version: DomainVersion,
        payload: PayloadId,
    ) -> Option<TaskDynamicFilterRead> {
        self.current
            .as_ref()
            .filter(|current| current.version() == version && payload.0 == version.get())
            .cloned()
    }

    pub fn seal(&self) {
        self.pending
            .lock()
            .expect("dynamic filter publisher")
            .sealed = true;
    }
}

#[must_use = "Run the commit notice and release the previous version on a cleanup job"]
pub(crate) struct FilterCommit {
    task: TaskIdentity,
    version: DomainVersion,
    previous: Option<TaskDynamicFilterRead>,
    notice: Option<Box<dyn TaskDynamicFilterCommittedNotice>>,
}

impl FilterCommit {
    pub fn finish(self) {
        if let Some(notice) = self.notice {
            notice.committed(self.task, self.version);
        }
        drop(self.previous);
    }
}

#[cfg(test)]
mod tests;
