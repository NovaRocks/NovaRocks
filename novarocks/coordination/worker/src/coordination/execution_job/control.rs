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

//! Worker stop, queue withdrawal and independently observed job exit.
use super::{Queue, Stage};
use crate::{TaskControl, TaskDisposal, WorkerLocalWork};
use novarocks_execution::runtime::task_measurements::TaskExecutionMeasurements;
use novarocks_execution_types::{AcceptedConclusion, TaskConclusion, TaskIdentity};
use novarocks_resource_api::stop::StopSource;
use novarocks_worker_decisions::proposal_summary::SourceId;
use std::{
    num::NonZeroU64,
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};

pub(crate) struct Control {
    pub signals: Arc<TaskSignals>,
    pub port: Arc<dyn TaskControl>,
    pub measurements: Arc<TaskExecutionMeasurements>,
}
impl std::ops::Deref for Control {
    type Target = TaskSignals;
    fn deref(&self) -> &TaskSignals {
        &self.signals
    }
}
impl Control {
    pub fn publish(
        &self,
        generation: u64,
        conclusion: TaskConclusion,
        source: Option<SourceId>,
    ) -> Option<TaskDisposal> {
        self.port.publish(
            AcceptedConclusion::new(
                self.task,
                NonZeroU64::new(generation).expect("conclusion generation"),
                conclusion,
            ),
            source,
        )
    }
}

pub struct TaskSignals {
    pub task: TaskIdentity,
    pub(crate) local: WorkerLocalWork,
    stop: StopSource,
    pub(crate) stage: Mutex<Stage>,
    queue: Arc<Queue>,
    changed: Condvar,
    wait: Mutex<bool>,
}

impl TaskSignals {
    pub(crate) fn new(task: TaskIdentity, local: WorkerLocalWork, queue: Arc<Queue>) -> Arc<Self> {
        Arc::new(Self {
            task,
            local,
            queue,
            stop: StopSource::new(),
            stage: Mutex::new(Stage::Queued),
            changed: Condvar::new(),
            wait: Mutex::new(false),
        })
    }
    pub fn stop(&self) -> crate::StopToken {
        self.stop.view()
    }
    pub fn is_stopped(&self) -> bool {
        self.stop.is_stopped()
    }
    pub fn enter(&self, stage: Stage) {
        *self.stage.lock().expect("task stage") = stage;
        tracing::trace!(task=%self.task, ?stage, "Task execution job entered stage");
    }
    pub fn begin_cleanup(&self) {
        self.local.begin_cleanup();
    }
    pub fn signal(&self) {
        self.local.begin_cleanup();
        self.stop.request_stop();
        self.queue.withdraw(self.task);
        let _wait = self.wait.lock().expect("task wait");
        self.changed.notify_all();
    }
    pub(crate) fn finished(&self) {
        *self.wait.lock().expect("task wait") = true;
        self.changed.notify_all();
        self.local.exited();
    }
    pub fn wait_until_stopped(&self, duration: Duration) -> bool {
        let wait = self.wait.lock().expect("task wait");
        let (exited, _) = self
            .changed
            .wait_timeout_while(wait, duration, |exited| !*exited && !self.is_stopped())
            .expect("task wait");
        *exited || self.is_stopped()
    }
}
