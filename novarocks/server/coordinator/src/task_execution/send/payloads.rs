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
//! Each physical replay borrows the same frozen task deployment.
use crate::task_execution::{
    creation::{CreateTaskIntent, PricedTaskCreation},
    error::TaskExecutionError,
};
use novarocks_attempt::start::PayloadRef;
use novarocks_execution_types::{OperationEnvelope, TaskIdentity};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock},
};
pub(crate) struct CreationSource {
    pub(super) task: TaskIdentity,
    seed: Mutex<Option<PricedTaskCreation>>,
    request: OnceLock<Result<CreateTaskIntent, TaskExecutionError>>,
}
impl CreationSource {
    pub(super) fn materialize(
        &self,
        envelope: OperationEnvelope,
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
        Ok(request.with_wait(envelope.max_wait()))
    }
}
pub(crate) struct SendPayloads {
    creations: BTreeMap<PayloadRef, Arc<CreationSource>>,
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
                            task: seed.seed.identity(),
                            seed: Mutex::new(Some(seed)),
                            request: OnceLock::new(),
                        }),
                    )
                })
                .collect(),
        }
    }
    #[cfg(test)]
    pub(crate) fn frozen_for_test(&self, payload: PayloadRef) -> &CreateTaskIntent {
        self.creations[&payload]
            .request
            .get()
            .unwrap()
            .as_ref()
            .unwrap()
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
    pub(crate) fn take(
        &mut self,
        task: TaskIdentity,
        payload: PayloadRef,
    ) -> Option<Arc<CreationSource>> {
        if self.creations.get(&payload)?.task != task {
            return None;
        }
        self.creations.remove(&payload)
    }
}
