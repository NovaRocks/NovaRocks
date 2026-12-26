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
    channel: u32,
    payload: Arc<dyn CodecOwnedContent>,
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
                frozen: false,
                committed: None,
                domains: BTreeMap::new(),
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
        channel: u32,
        payload: Arc<dyn CodecOwnedContent>,
        notice: Option<Box<dyn TaskDynamicFilterCommittedNotice>>,
    ) -> DynamicFilterSubmission {
        let Some(publisher) = self.0.upgrade() else {
            return DynamicFilterSubmission::Sealed;
        };
        let candidate = Candidate {
            channel,
            payload,
            notice,
        };
        let mut pending = publisher.pending.lock().expect("dynamic filter publisher");
        if pending.sealed {
            return DynamicFilterSubmission::Sealed;
        }
        // Allocate the version under the enqueue lock. An unsuccessful send
        // cannot consume a version or leave a candidate behind.
        let Some(version) = pending.last.map_or(Some(DomainVersion::FIRST), |last| {
            last.get()
                .checked_add(1)
                .and_then(|n| DomainVersion::new(n).ok())
        }) else {
            pending.sealed = true;
            tracing::warn!(task=%publisher.task, "dynamic filter version space exhausted");
            return DynamicFilterSubmission::Sealed;
        };
        if publisher
            .sender
            .send(NodeMessage::FilterPublished {
                task: publisher.task,
                version,
                domain_count: 1,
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

// Design: ADR-0415 (docs/adr/ADR-0415-deliver-runtime-filter-feedback-by-original-task.md)
/// Owned by the node writer. Retire this object on a cleanup job with any
/// candidates that reached the queue after the Task became terminal.
pub(crate) struct TaskDynamicFilters {
    task: TaskIdentity,
    pending: Arc<Mutex<Pending>>,
    frozen: bool,
    committed: Option<DomainVersion>,
    domains: BTreeMap<u32, (DomainVersion, Arc<dyn CodecOwnedContent>)>,
}

impl TaskDynamicFilters {
    /// Status and read effects are applied in order, even when several filter
    /// advertisements and reads were decided in the same writer turn.
    pub fn commit(&mut self, version: DomainVersion) -> Option<FilterCommit> {
        if self.committed == Some(version) {
            return None;
        }
        let Candidate {
            channel,
            payload,
            notice,
        } = self
            .pending
            .lock()
            .expect("dynamic filter publisher")
            .versions
            .remove(&version)
            .expect("advertised filter version");
        let previous = self.domains.insert(channel, (version, payload));
        self.committed = Some(version);
        Some(FilterCommit {
            task: self.task,
            version,
            previous,
            notice,
        })
    }

    fn snapshot(&self, version: DomainVersion) -> TaskDynamicFilterRead {
        TaskDynamicFilterRead::new(version, self.domains.values().cloned())
    }

    pub fn read(
        &mut self,
        version: DomainVersion,
        payload: PayloadId,
        acknowledged: Option<DomainVersion>,
    ) -> Option<TaskDynamicFilterRead> {
        if self.committed != Some(version)
            || payload.0 != version.get()
            || acknowledged > self.committed
        {
            return None;
        }
        if let Some(ack) = acknowledged {
            self.domains.retain(|_, (v, _)| *v > ack);
        }
        Some(self.snapshot(version))
    }

    /// Pending candidates remain with the execution for disposal on its cleanup job.
    pub fn seal(&mut self) -> Option<TaskDynamicFilterRead> {
        let mut pending = self.pending.lock().expect("dynamic filter publisher");
        if self.frozen {
            return None;
        }
        self.frozen = true;
        pending.sealed = true;
        drop(pending);
        self.committed
            .map(|v| TaskDynamicFilterRead::new(v, std::mem::take(&mut self.domains).into_values()))
    }
}

#[must_use = "Run the commit notice and release the previous version on a cleanup job"]
pub(crate) struct FilterCommit {
    task: TaskIdentity,
    version: DomainVersion,
    previous: Option<(DomainVersion, Arc<dyn CodecOwnedContent>)>,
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
