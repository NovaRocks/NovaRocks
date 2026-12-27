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
use crate::attempt_handoff as handoff;
use crate::preparation::credentials::AttemptCredentialStorage;
use novarocks_coordination::diagnostics::profile::ProfileDiagnosticObserver;
use novarocks_coordination::protocol_facts::AttemptProtocolFactsReceiver;
use std::sync::Arc;

/// These are the original attempt's concrete receiving capabilities. This
/// container neither grants Ready nor authorizes publication by itself.
pub struct AttemptHandoffResources {
    protocol: AttemptProtocolFactsReceiver,
    credentials: Option<Arc<AttemptCredentialStorage>>,
    profile: Option<ProfileDiagnosticObserver>,
}

impl AttemptHandoffResources {
    pub fn new(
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
    #[cfg(any(test, feature = "test-support"))]
    pub fn observed_credentials(&self) -> Option<&Arc<AttemptCredentialStorage>> {
        self.credentials.as_ref()
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn has_profile(&self) -> bool {
        self.profile.is_some()
    }
    pub fn into_parts(
        self,
    ) -> (
        AttemptProtocolFactsReceiver,
        Option<Arc<AttemptCredentialStorage>>,
        Option<ProfileDiagnosticObserver>,
    ) {
        (self.protocol, self.credentials, self.profile)
    }
}
pub type AttemptHandoffProducer = handoff::AttemptHandoffProducer<AttemptHandoffResources>;
pub type AttemptHandoffReserveView = handoff::AttemptHandoffReserveView<AttemptHandoffResources>;
pub type AttemptHandoffOfferPort = handoff::AttemptHandoffOfferPort<AttemptHandoffResources>;
pub type AttemptHandoffClaimPort = handoff::AttemptHandoffClaimPort<AttemptHandoffResources>;

pub fn attempt_handoff_mailbox() -> (AttemptHandoffOfferPort, AttemptHandoffClaimPort) {
    handoff::attempt_handoff_mailbox()
}
