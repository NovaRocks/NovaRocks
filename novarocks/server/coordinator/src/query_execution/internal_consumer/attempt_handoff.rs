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

//! Concrete receiving capabilities bound to the fixed internal consumer.
use crate::task_execution::profile_diagnostics::ProfileDiagnosticObserver;
use novarocks_coordination::protocol_facts::AttemptProtocolFactsReceiver;
use novarocks_query::attempt_handoff as handoff;
use novarocks_query::preparation::credentials::AttemptCredentialStorage;
use std::sync::Arc;

/// These are the original attempt's concrete receiving capabilities. This
/// container neither grants Ready nor authorizes publication by itself.
pub(crate) struct AttemptHandoffResources {
    protocol: AttemptProtocolFactsReceiver,
    credentials: Option<Arc<AttemptCredentialStorage>>,
    profile: Option<ProfileDiagnosticObserver>,
}

impl AttemptHandoffResources {
    pub(crate) fn new(
        protocol: AttemptProtocolFactsReceiver,
        credentials: Option<Arc<AttemptCredentialStorage>>,
        profile: Option<ProfileDiagnosticObserver>,
    ) -> Self {
        Self {
            protocol,
            credentials,
            profile,
        }
    }
}

impl AttemptHandoffResources {
    pub(crate) fn into_parts(
        self,
    ) -> (
        AttemptProtocolFactsReceiver,
        Option<Arc<AttemptCredentialStorage>>,
        Option<ProfileDiagnosticObserver>,
    ) {
        (self.protocol, self.credentials, self.profile)
    }
}
pub(crate) type AttemptHandoffProducer = handoff::AttemptHandoffProducer<AttemptHandoffResources>;
pub(crate) type AttemptHandoffReserveView =
    handoff::AttemptHandoffReserveView<AttemptHandoffResources>;
pub(crate) type AttemptHandoffOfferPort = handoff::AttemptHandoffOfferPort<AttemptHandoffResources>;
pub(crate) type AttemptHandoffClaimPort = handoff::AttemptHandoffClaimPort<AttemptHandoffResources>;

pub(crate) fn attempt_handoff_mailbox() -> (AttemptHandoffOfferPort, AttemptHandoffClaimPort) {
    handoff::attempt_handoff_mailbox()
}
#[cfg(all(test, novarocks_dev_controls))]
mod tests;
