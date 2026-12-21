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

//! Credentialed RPC transport execution for the pure Attempt owner.
//!
//! The actor retains frozen requests and reports through actual Join. Protocol retries stay in the attempt.

mod actor_adapter;
mod call_source;
mod counter_window;
mod covered;
pub(crate) use counter_window::CounterWindow;
mod creation_header_material;
mod effect_source;
mod execute;
mod failure_abort;
mod payloads;
mod port_jobs;
mod prepare;
mod process_observation;
mod receipt_input;
mod releases;
mod send;
mod send_binding;
mod send_key;
mod send_reports;
mod send_source;
mod settlement;
mod source_ports;
#[cfg(test)]
mod tests;

// Only these controlled original-object entry points are exposed to the host.
#[cfg(test)]
pub(crate) use actor_adapter::handoff_actor_transport;
pub(crate) use actor_adapter::{
    ActorTransportExecutor, ActorTransportWork, BoundActorTransport, prepare_actor_pump,
    prepare_actor_transport,
};
pub(crate) use call_source::{AttemptCallOwner, AttemptCallSource};
pub(crate) use covered::{
    AttemptSubscriptions, FrozenSubscriptionStageInputs, StagedSubscriptionEndpoints,
    SubscriptionEndpointError, SubscriptionEndpoints, retire_unpublished_endpoints,
    stage_subscription_endpoints,
};
pub(crate) use creation_header_material::{
    AttemptCreationHeaderMaterial, CreationHeaderMaterialPreparation,
};
pub(crate) use effect_source::{
    AttemptFailureBinding, AttemptSendSource, AttemptTransportExecutor, AttemptTransportSource,
};
#[cfg(test)]
pub(crate) use failure_abort::SingleSendError;
pub(crate) use failure_abort::{BackendFailureCleanup, FailureAbortAttempt, FailureResidualPort};
pub(crate) use payloads::SendPayloads;
#[cfg(test)]
pub(crate) use prepare::PreparationFailure;
pub(crate) use process_observation::AttemptProcessObserver;
pub(crate) use receipt_input::BackendReceiptInput;
pub(in crate::task_execution::host) use releases::TransportReleases;
pub(crate) use send::BoundSend;
pub(crate) use send_binding::{FrozenSendRequests, PreparedSendBatch, SendBindingError};
pub(crate) use send_key::SendKey;
pub(crate) use send_reports::{
    ActorSendReports, BackendProgressInput, SendMemberReport, SendReportRetirement,
    SendReportRetirementStep, SendReportReturn, SendReportRows,
};
pub(crate) use send_source::{PreparedActorSend, SendContext};
pub(crate) use source_ports::BodyOutcome;
#[cfg(test)]
pub(crate) use tests::fixtures::{
    OriginalSendHandoff, OriginalSendHandoffFixture, OriginalSendRelease, OriginalSendTarget,
};
