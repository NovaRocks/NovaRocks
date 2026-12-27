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

//! Stable Worker-owned reasons. Classification stays with each producer.
use novarocks_execution_types::failure::{FailureReason, domain};
use std::num::NonZeroU16;
#[derive(Clone, Copy)]
#[repr(u16)]
pub(crate) enum WorkerFailureReason {
    RootOutputRowCount = 10,
    RootCapacity = 30,
    RootBackingReservation = 38,
    RootPayloadContract = 42,
    RootReadIdentity = 43,
    RootChannelClosed = 46,
    PreparedRootSink = 48,
    PreparedRootTask = 49,
    RootReadUnknown = 165,
    RootControlReadCapacity = 170,
    RootControlReadAdmission = 171,
    NodeExecutionMissing = 173,
    UnownedStopReport = 47,
    DomainAfterSeal = 62,
    CredentialLeaseRepeated = 65,
    PreparationOwnerUnavailable = 145,

    ConnectorScopeRebound = 1,
    ConnectorBeforeAdmission = 3,
    ConnectorWrongScope = 4,
    ConnectorWrongExecution = 5,
    ScanOutputSlots = 7,
    ScanStreamReclaimed = 8,
    RuntimeFilterInvalidContract = 12,
    RuntimeFilterParticipantMismatch = 13,
    ScanMissingExecutionSource = 14,
    FilterTransportIdentityKindMismatch = 101,
    FilterTransportPayloadRequired = 102,
    FilterTransportPayloadForbidden = 103,
    FilterTransportProducerOpenRequired = 104,
    FilterTransportProducerOpenForbidden = 105,
    FilterTransportAcceptStatusRequired = 106,
    FilterTransportAcceptStatusForbidden = 107,
    FilterTransportZeroLocalPartitionCount = 108,
    FilterTransportEmptyRejectionReason = 109,
    CatalogExecutionLeaseUnavailable = 140,
    CatalogExecutionReadUnavailable = 141,
    CatalogExecutionWriteUnavailable = 142,
    ReadRegistrationPoisoned = 143,
    ReadRegistrationDuplicate = 144,
}

impl WorkerFailureReason {
    pub(crate) const fn reason(self) -> FailureReason {
        FailureReason::new(domain::WORKER, NonZeroU16::new(self as u16).unwrap())
    }
}

#[test]
fn missing_node_execution_keeps_its_stable_code() {
    let reason = WorkerFailureReason::NodeExecutionMissing.reason();
    assert_eq!(reason.domain(), domain::WORKER.get());
    assert_eq!(reason.code(), 173);
}
