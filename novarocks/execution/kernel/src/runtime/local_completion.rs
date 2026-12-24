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

//! Test-only caller of the same execution job used for compiled Tasks.
//! Tests can inspect the stopped group before retiring its original resources.
use super::*;
use tokio::sync::oneshot;
type Result = super::super::ExecutionResult<()>;

pub(crate) struct TestExecution {
    job: JobTaskExecution,
    stopped: oneshot::Receiver<Result>,
}
impl PreparedTaskExecution {
    pub(crate) fn start(self) -> TestExecution {
        let initial = self.start_failure.map(|failure| {
            super::super::ExecutionFailure::from(novarocks_functions::KernelFailure::Internal(
                novarocks_functions::KernelDiagnostic::new(failure.detail()),
            ))
        });
        self.launch(initial)
    }
    pub(crate) fn start_failed(
        self,
        error: impl Into<super::super::ExecutionFailure>,
    ) -> TestExecution {
        self.launch(Some(error.into()))
    }
    fn launch(self, initial: Option<super::super::ExecutionFailure>) -> TestExecution {
        let (tx, stopped) = oneshot::channel();
        let mut job = self.into_execution_job(tx);
        if job.start(initial) == StartOutcome::Unstarted {
            futures::executor::block_on(std::future::poll_fn(|cx| job.poll_unstarted(cx)));
        }
        TestExecution { job, stopped }
    }
}
impl TestExecution {
    pub(crate) fn cancel(&mut self, reason: TaskCancelDetail) {
        self.job.interrupt(reason.detail());
    }
    pub(crate) fn group_stopped(&mut self) -> Result {
        futures::executor::block_on(&mut self.stopped).expect("one group stop")
    }
    pub(crate) fn retire(self, stopped: Result) -> LocalTaskTerminalFact {
        self.job.retire(stopped)
    }
    pub(crate) fn join(mut self) -> LocalTaskTerminalFact {
        let stopped = self.group_stopped();
        self.retire(stopped)
    }
    pub(crate) fn is_stopped(&self) -> bool {
        !self.stopped.is_empty()
    }
}
