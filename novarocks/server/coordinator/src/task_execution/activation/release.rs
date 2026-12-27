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

//! Release the exact captures on the data runtime. A job result does not prove its exit.

use crate::{
    query_execution::{
        attempt_initialization::AttemptReady,
        internal_consumer::attempt_handoff::AttemptHandoffProducer,
    },
    task_execution::profile_diagnostics::ProfileDiagnosticObserver,
};
#[cfg(test)]
pub(crate) use novarocks_coordination::runtime::release::Release;
#[cfg(test)]
pub(crate) use novarocks_coordination::runtime::release::ResourceExit;
use novarocks_query::preparation::artifact::{
    ManifestBoundAttemptOriginals, TaskExecutionPreparedQuery,
};
use novarocks_query::preparation::credentials::AttemptCredentialStorage;
use std::sync::Arc;
#[cfg(test)]
pub(crate) type ReleaseInputs =
    novarocks_coordination::runtime::release::ReleaseInputs<crate::coordination::Coordinator>;
/// Only the activation and release jobs may touch these values. An unwind
/// during disposal leaves every remaining field in the original slot.
#[derive(Default)]
pub(crate) struct BackendOriginals {
    #[cfg(test)]
    pub(crate) disposal_gate: Option<std::sync::Weak<crate::fixtures::recipe::HoldGate>>,
    pub(crate) inputs: Option<ManifestBoundAttemptOriginals>,
    pub(crate) prepared:
        Option<TaskExecutionPreparedQuery<novarocks_proto::novarocks::RuntimeFilterContribution>>,
    pub(crate) credentials: Option<Arc<AttemptCredentialStorage>>,
    pub(crate) ready: Option<AttemptReady>,
    pub(crate) handoff: Option<AttemptHandoffProducer>,
    pub(crate) profile: Option<ProfileDiagnosticObserver>,
}

impl novarocks_coordination::runtime::ports::ReleaseOriginals for BackendOriginals {
    fn release(&mut self) {
        #[cfg(test)]
        if let Some(gate) = self.disposal_gate.take().and_then(|gate| gate.upgrade()) {
            tokio::task::block_in_place(|| gate.wait());
        }
        if let Some(handoff) = &mut self.handoff {
            handoff.retire_unclaimed();
        }
        drop(self.inputs.take());
        drop(self.prepared.take());
        drop(self.credentials.take());
        drop(self.ready.take());
        drop(self.handoff.take());
        drop(self.profile.take());
    }
}
