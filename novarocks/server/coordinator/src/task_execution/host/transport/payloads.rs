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

//! A physical send borrows the original task material through its real exit.
//! Projection runs only on the credentialed transport executor.
use crate::task_execution::{
    creation::{CreateTaskIntent, PricedTaskCreation},
    error::TaskExecutionError,
};
use novarocks_attempt::{failure::HostFailureRef, start::PayloadRef};
use novarocks_execution_types::{OperationEnvelope, TaskIdentity};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock},
};
pub(super) type FailureRecords = Arc<Mutex<BTreeMap<HostFailureRef, TaskExecutionError>>>;
#[cfg(test)]
type CreationObserver = Arc<dyn Fn(super::SendKey, &CreateTaskIntent) + Send + Sync>;

pub(super) struct CreationSource {
    #[cfg(test)]
    observer: OnceLock<CreationObserver>,
    pub(super) task: TaskIdentity,
    seed: Mutex<Option<PricedTaskCreation>>,
    request: OnceLock<Result<CreateTaskIntent, TaskExecutionError>>,
}
impl CreationSource {
    pub(super) fn materialize(
        &self,
        envelope: OperationEnvelope,
        #[cfg(test)] key: super::SendKey,
    ) -> Result<CreateTaskIntent, TaskExecutionError> {
        let request = self
            .request
            .get_or_init(|| {
                let original = self
                    .seed
                    .lock()
                    .unwrap()
                    .take()
                    .expect("one original creation");
                let parts = original.seed.freeze(original.deployment_bytes)?;
                Ok(CreateTaskIntent::new(envelope, self.task, parts))
            })
            .as_ref()
            .map_err(Clone::clone)?;
        if request.envelope().operation_id() != envelope.operation_id() {
            return Err(TaskExecutionError::Schedule(
                "replay changed creation operation".into(),
            ));
        }
        #[cfg(test)]
        if let Some(observer) = self.observer.get() {
            observer(key, request);
        }
        Ok(request.with_wait(envelope.max_wait()))
    }
}
pub(crate) struct SendPayloads {
    creations: BTreeMap<PayloadRef, Arc<CreationSource>>,
    failures: FailureRecords,
    #[cfg(test)]
    pub(crate) send_work_observer:
        Option<Box<dyn Fn(novarocks_control_runtime_core::identity::WorkId) + Send>>,
}
impl SendPayloads {
    pub(crate) fn new(creations: BTreeMap<PayloadRef, PricedTaskCreation>) -> Self {
        Self {
            creations: creations
                .into_iter()
                .map(|(reference, seed)| {
                    (
                        reference,
                        Arc::new(CreationSource {
                            #[cfg(test)]
                            observer: OnceLock::new(),
                            task: seed.seed.identity(),
                            seed: Mutex::new(Some(seed)),
                            request: OnceLock::new(),
                        }),
                    )
                })
                .collect(),
            failures: FailureRecords::default(),
            #[cfg(test)]
            send_work_observer: None,
        }
    }
    #[cfg(test)]
    pub(crate) fn observe_create_grants_for_test(
        &mut self,
        observer: impl Fn(super::SendKey, &CreateTaskIntent) + Send + Sync + 'static,
    ) {
        let observer: CreationObserver = Arc::new(observer);
        for source in self.creations.values() {
            assert!(source.observer.set(observer.clone()).is_ok());
        }
    }

    pub(super) fn get(
        &self,
        task: TaskIdentity,
        payload: PayloadRef,
    ) -> Option<Arc<CreationSource>> {
        self.creations
            .get(&payload)
            .filter(|row| row.task == task)
            .cloned()
    }
    pub(super) fn take(
        &mut self,
        task: TaskIdentity,
        payload: PayloadRef,
    ) -> Option<Arc<CreationSource>> {
        if self.creations.get(&payload)?.task != task {
            return None;
        }
        self.creations.remove(&payload)
    }
    pub(super) fn take_unclaimed(&mut self) -> Option<Arc<CreationSource>> {
        self.creations.pop_first().map(|(_, row)| row)
    }
    pub(super) fn is_drained(&self) -> bool {
        self.creations.is_empty() && self.failures.lock().unwrap().is_empty()
    }
    pub(super) fn failure_records(&self) -> FailureRecords {
        self.failures.clone()
    }

    #[cfg(test)]
    pub(crate) fn failure_records_for_fixture(
        &self,
    ) -> std::sync::Weak<Mutex<BTreeMap<HostFailureRef, TaskExecutionError>>> {
        Arc::downgrade(&self.failures)
    }

    /// Borrow the exact admission failure without taking its rich owner.
    #[cfg(test)]
    pub(crate) fn workload_failure_for_fixture(
        records: &std::sync::Weak<Mutex<BTreeMap<HostFailureRef, TaskExecutionError>>>,
        reference: HostFailureRef,
    ) -> Option<novarocks_workload_control::WorkError> {
        let original = records.upgrade()?;
        let records = original.lock().expect("original admission failure records");
        match records.get(&reference)? {
            TaskExecutionError::Workload(error) => Some(error.clone()),
            _ => None,
        }
    }

    pub(super) fn take_unselected_failure(
        &mut self,
    ) -> Option<(HostFailureRef, TaskExecutionError)> {
        self.failures.lock().unwrap().pop_first()
    }

    pub(super) fn project_failure(
        &self,
        reference: HostFailureRef,
    ) -> Option<novarocks_query::execution_error::ExecutionFailureInput> {
        self.failures
            .lock()
            .unwrap()
            .get(&reference)
            .map(TaskExecutionError::preparation_input)
    }
}
