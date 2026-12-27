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

//! Hold at most one versioned result until the attempt admits that exact read.
use crate::split::supply::ScanAnswer;
use novarocks_attempt::failure::AttemptFailure;
use novarocks_attempt::{
    failure::HostFailureRef,
    input::{DynamicFilterRead, ExecutorFact},
    start::PayloadRef,
};
use novarocks_coordination_types::{AttemptActionId, AttemptRequestToken};
use novarocks_execution_types::{DomainVersion, TaskIdentity, TaskOperationId};
use std::fmt;
use std::{
    num::NonZeroU64,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

/// Why one dynamic filter read produced no answer.
///
/// The two are acted on differently and must not be collapsed. `Unavailable`
/// means the read did not complete -- the next turn asks again, and the split
/// source keeps waiting inside its own cap. `Refused` ends this read
/// without retry, including permanent protocol and capacity failures.
#[derive(Clone, Debug)]
pub enum DynamicFilterReadError {
    Unavailable(String),
    Refused(String),
}

impl fmt::Display for DynamicFilterReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(detail) | Self::Refused(detail) => formatter.write_str(detail),
        }
    }
}

/// What one dynamic filter read answered.
///
/// A version of `None` is the settled "nothing to fetch": either the task has
/// advertised nothing at all, or it went terminal and no longer retains the
/// payload it advertised. Both are answers, not failures -- the split source's
/// own wait cap degrades to unpruned enumeration -- so neither is an error
/// here.
#[derive(Clone, Debug)]
pub struct FilterRead {
    version: Option<DomainVersion>,
    feedback: Vec<novarocks_execution_types::filter_feedback::TaskRuntimeFilterFeedback>,
}

impl FilterRead {
    pub fn new(
        version: Option<DomainVersion>,
        feedback: Vec<novarocks_execution_types::filter_feedback::TaskRuntimeFilterFeedback>,
    ) -> Self {
        Self { version, feedback }
    }
    pub const fn version(&self) -> Option<DomainVersion> {
        self.version
    }

    pub fn feedback(
        &self,
    ) -> &[novarocks_execution_types::filter_feedback::TaskRuntimeFilterFeedback] {
        &self.feedback
    }
}

pub trait FilterReadPort: Send + Sync + 'static {
    fn dynamic_filters_async(
        &self,
        operation: TaskOperationId,
        identity: TaskIdentity,
        acknowledged: Option<DomainVersion>,
    ) -> futures::future::BoxFuture<'_, Result<FilterRead, DynamicFilterReadError>>;
}

/// One binding to the feedback used to open this execution's scan sources.
pub trait FilterOwner: Send + Sync + 'static {
    type Read: Send;
    type Inquiry;
    type Failure;
    fn read(
        &self,
        operation: TaskOperationId,
        task: TaskIdentity,
        acknowledged: Option<DomainVersion>,
    ) -> impl Future<Output = Result<Self::Read, DynamicFilterReadError>> + Send;
    fn version(read: &Self::Read) -> Option<DomainVersion>;
    fn admit_read(&self, task: TaskIdentity, read: Self::Read) -> Result<(), Self::Failure>;
    fn answer(&self, inquiry: &Self::Inquiry) -> ScanAnswer;
    fn refused(detail: String) -> Self::Failure;
    fn project(id: HostFailureRef, error: &Self::Failure) -> AttemptFailure;
    fn close(&self);
}
/// The writer registers the cause before submitting the corresponding fact.
pub struct FilterResult<E> {
    pub fact: ExecutorFact,
    pub cause: Option<(HostFailureRef, E)>,
    /// What the admission changed for scans that still asked.
    pub answers: Vec<ScanAnswer>,
}

struct Ready<R> {
    task: TaskIdentity,
    payload: PayloadRef,
    read: R,
}

/// Each Task may have a read in progress. Only its matching admission
/// consumes its payload. The core owns advertisement checks and the cursor.
pub struct DynamicFilters<P: FilterOwner> {
    pump: PayloadRef,
    owner: P,
    closed: AtomicBool,
    ready: Mutex<std::collections::BTreeMap<AttemptRequestToken, Ready<P::Read>>>,
}

impl<P: FilterOwner> DynamicFilters<P> {
    pub fn new(pump: PayloadRef, owner: P) -> Arc<Self> {
        Arc::new(Self {
            pump,
            owner,
            closed: AtomicBool::new(false),
            ready: Mutex::default(),
        })
    }

    pub const fn reference(&self) -> PayloadRef {
        self.pump
    }

    /// Stop split assignment before closing the feedback required by its
    /// deferred sources. A previously issued read still owes its own result.
    pub fn close(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.owner.close();
            self.ready.lock().expect("dynamic filter payload").clear();
        }
    }

    pub async fn read(
        &self,
        action: AttemptActionId,
        request: AttemptRequestToken,
        task: TaskIdentity,
        operation: TaskOperationId,
        acknowledged: Option<DomainVersion>,
        payload: PayloadRef,
    ) -> FilterResult<P::Failure> {
        let result = if self.closed.load(Ordering::Acquire) {
            Err(DynamicFilterReadError::Unavailable(
                "dynamic filter feedback stopped before the original read started".into(),
            ))
        } else {
            self.owner.read(operation, task, acknowledged).await
        };
        self.read_result(action, request, task, payload, result)
    }

    fn read_result(
        &self,
        action: AttemptActionId,
        request: AttemptRequestToken,
        task: TaskIdentity,
        payload: PayloadRef,
        result: Result<P::Read, DynamicFilterReadError>,
    ) -> FilterResult<P::Failure> {
        let failure = HostFailureRef(NonZeroU64::new(action.get()).expect("filter read action"));
        let mut cause = None;
        let result = match result {
            Ok(read) => match P::version(&read) {
                Some(version) => {
                    let mut ready = self.ready.lock().expect("dynamic filter payload");
                    if !self.closed.load(Ordering::Acquire) {
                        ready.insert(
                            request,
                            Ready {
                                task,
                                payload,
                                read,
                            },
                        );
                    }
                    DynamicFilterRead::Available {
                        version,
                        feedback: payload,
                    }
                }
                None => DynamicFilterRead::Empty,
            },
            Err(DynamicFilterReadError::Unavailable(_)) => DynamicFilterRead::Unavailable(failure),
            Err(DynamicFilterReadError::Refused(detail)) => {
                let error = P::refused(format!(
                    "dynamic filter read for task {task} was refused: {detail}"
                ));
                let refused = P::project(failure, &error);
                cause = Some((failure, error));
                DynamicFilterRead::Refused(refused)
            }
        };
        FilterResult {
            fact: ExecutorFact::DynamicFiltersRead {
                request,
                task,
                result,
            },
            cause,
            answers: Vec::new(),
        }
    }

    /// Blocking job. The feedback owner decodes domains and applies them in
    /// order. Earlier accepted channels survive a later rejection.
    pub fn admit(
        &self,
        action: AttemptActionId,
        request: AttemptRequestToken,
        task: TaskIdentity,
        version: DomainVersion,
        payload: PayloadRef,
        inquiries: &[P::Inquiry],
    ) -> FilterResult<P::Failure> {
        let ready = {
            let mut held = self.ready.lock().expect("dynamic filter payload");
            match held.entry(request) {
                std::collections::btree_map::Entry::Occupied(entry)
                    if entry.get().task == task
                        && entry.get().payload == payload
                        && P::version(&entry.get().read) == Some(version) =>
                {
                    Some(entry.remove())
                }
                _ => None,
            }
        };
        let admitted = match ready {
            Some(ready) => self.owner.admit_read(task, ready.read),
            None => Err(P::refused(format!(
                "no matching dynamic filter payload for task {task} at version {}",
                version.get()
            ))),
        };
        let failure =
            HostFailureRef(NonZeroU64::new(action.get()).expect("filter admission action"));
        let result = admitted
            .as_ref()
            .map(|_| ())
            .map_err(|error| P::project(failure, error));
        FilterResult {
            fact: ExecutorFact::DynamicFilterFeedbackAdmitted {
                request,
                task,
                result,
            },
            answers: match admitted {
                Ok(()) => inquiries
                    .iter()
                    .map(|inquiry| self.owner.answer(inquiry))
                    .collect(),
                Err(_) => Vec::new(),
            },
            cause: admitted.err().map(|error| (failure, error)),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn has_pending_read(&self) -> bool {
        self.pending_reads() != 0
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn pending_reads(&self) -> usize {
        self.ready.lock().unwrap().len()
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn owner(&self) -> &P {
        &self.owner
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn provide(
        &self,
        action: AttemptActionId,
        request: AttemptRequestToken,
        task: TaskIdentity,
        payload: PayloadRef,
        result: Result<P::Read, DynamicFilterReadError>,
    ) -> FilterResult<P::Failure> {
        self.read_result(action, request, task, payload, result)
    }
}
