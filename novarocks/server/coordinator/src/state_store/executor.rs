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

//! The StateStore host owns this instance; a bound original can only submit.

use novarocks_coordination_types::ExecutorKind;
use novarocks_query::cpu::{
    ElasticExecutor, ElasticExecutorObservation, ElasticExecutorOwner, ExecutorOriginalJob,
    OriginalJobSubmitter,
};
use std::time::Instant;

pub(crate) struct StateStoreExecutor(ElasticExecutorOwner);

#[derive(Clone)]
pub(crate) struct StateStoreJobSubmitter(ElasticExecutor);

impl StateStoreExecutor {
    pub(crate) fn new() -> Self {
        Self(ElasticExecutorOwner::new(
            ExecutorKind::StateStore,
            "state-store",
        ))
    }

    pub(crate) fn executor(&self) -> StateStoreJobSubmitter {
        StateStoreJobSubmitter(self.0.executor())
    }

    pub(crate) fn observation(&self) -> ElasticExecutorObservation {
        self.0.observation()
    }

    pub(crate) async fn shutdown_until(&mut self, deadline: Instant) -> Result<(), String> {
        self.0.shutdown_until(deadline).await
    }

    pub(crate) fn request_shutdown_for_process_exit(&self) {
        self.0.request_shutdown_for_process_exit();
    }
}

impl StateStoreJobSubmitter {
    pub(super) fn original<O: ExecutorOriginalJob>(&self) -> OriginalJobSubmitter<O> {
        self.0.original_submitter()
    }

    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn start_test_job<T, F>(
        &self,
        work: F,
    ) -> Result<
        novarocks_query::cpu::ExecutorJobReceipt<T>,
        novarocks_query::cpu::ElasticPublishRefusal,
    >
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.0.start_job(work)
    }

    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn fail_next_thread_spawn_for_test(&self, error: std::io::Error) {
        self.0.fail_next_thread_spawn_for_test(error);
    }
}
