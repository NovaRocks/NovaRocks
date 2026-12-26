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

//! One-shot interruptions at ownership transfers. Each belongs to one execution.

use novarocks_logical_execution::input::LogicalInput;
use parking_lot::Mutex;
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Fault {
    Activated,
    Bootstrap,
    FirstDispatch,
    HeaderRegistered,
    ReleaseRegistered,
    BeforeRelease,
    BeforeStatement,
    BeforeEnd,
    /// The result already failed when End reaches the consumer.
    EndRefused,
    /// The consumer itself failed and cannot even publish the failure.
    ConsumerFailedBeforeEnd,
    AfterEnd,
    EndJob,
    RootAckClaimed,
    Supervisor,
    ActivateJob,
    /// The collector already owns the Task's stop.
    StopCollected,
    /// The collector already owns the readiness credential.
    ReadyCollected,
    /// Activation returns an error instead of panicking.
    RefuseActivation,
    SendBeforeReport,
    SendAfterReport,
    Reader,
    Diagnostic,
    Split,
    SplitWoken,
}

/// A writer step that a test input can directly follow.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Step {
    EndSlotReady,
    EndHandedOff,
}

#[derive(Default)]
pub(crate) struct Probe {
    /// Applied right behind the named step, as later messages of its batch.
    pub(crate) behind: Mutex<Vec<(Step, LogicalInput)>>,
    pub(crate) scans: std::sync::OnceLock<Box<[novarocks_execution_types::PlanNodeId]>>,
    pub(crate) applied: std::sync::OnceLock<
        tokio::sync::mpsc::UnboundedSender<novarocks_attempt::input::ObservationEvent>,
    >,
    pub(crate) statement_until: std::sync::OnceLock<std::time::Instant>,
    pub(crate) detached: tokio::sync::Notify,
    /// The writer applied the reader's report that it consumed End.
    pub(crate) end_consumed: tokio::sync::Notify,
    pub(crate) ack_joined: std::sync::OnceLock<()>,
    #[cfg(novarocks_dev_controls)]
    /// Hold the supervisor's report after an interruption at the End handoff.
    pub(crate) after_end: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    /// Hold the injected Split failure until the original Task has been observed.
    pub(crate) before_split_panic: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    pending: Mutex<VecDeque<Fault>>,
    fired: Mutex<Vec<Fault>>,
}
impl Probe {
    pub(crate) fn arm(&self, faults: &[Fault]) {
        self.pending.lock().extend(faults);
    }
    pub(crate) fn take(&self, fault: Fault) -> bool {
        let mut pending = self.pending.lock();
        if pending.front() != Some(&fault) {
            return false;
        }
        pending.pop_front();
        self.fired.lock().push(fault);
        true
    }
    pub(crate) fn followers(&self, step: Step) -> Vec<LogicalInput> {
        self.behind
            .lock()
            .extract_if(.., |(at, _)| *at == step)
            .map(|(_, input)| input)
            .collect()
    }
    pub(crate) fn stop_at(&self, fault: Fault) {
        if self.take(fault) {
            panic!("interrupted at {fault:?}");
        }
    }
    pub(crate) fn fired(&self) -> Vec<Fault> {
        self.fired.lock().clone()
    }
}
