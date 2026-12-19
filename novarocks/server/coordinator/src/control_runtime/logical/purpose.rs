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

//! Fixed purpose routing; no node execution count contributes source positions.
use super::{
    adapter::LogicalHostEffect,
    geometry::{ATTEMPT_PURPOSES, EXECUTION_PURPOSES},
};
use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_logical_execution::{
    effect::{
        BackendEffect as N, ConsumerEffect as C, GovernanceEffect as G, LogicalEffectBody as E,
        RelayEffect as R,
    },
    start::LogicalStart,
};

pub(super) struct LogicalPurposes {
    original: AttemptActivationIdentity,
}
impl LogicalPurposes {
    pub(super) fn new(start: &LogicalStart) -> Self {
        Self {
            original: start.first_attempt.activation,
        }
    }
    pub(super) fn activation(&self, a: AttemptActivationIdentity) -> Option<usize> {
        (a == self.original).then_some(0)
    }
    pub(super) fn effect(&self, body: &LogicalHostEffect) -> Option<usize> {
        let mut a = None;
        let mut global = false;
        let n = match body {
            LogicalHostEffect::JoinReadiness(_) => {
                global = true;
                15
            }
            LogicalHostEffect::Bootstrap => {
                global = true;
                14
            }
            LogicalHostEffect::ClientCloseObservation => {
                global = true;
                16
            }
            LogicalHostEffect::PortDelivered(activation) => {
                a = Some(*activation);
                15
            }
            LogicalHostEffect::Protocol(effect) => match &effect.body {
                E::Backend(effect) => match effect {
                    N::ActivateAttempt { activation, .. } => {
                        a = Some(*activation);
                        0
                    }
                    N::RunAttempt { activation } => {
                        a = Some(*activation);
                        1
                    }
                    // Read close precedes resource cleanup. The SAME paid
                    // position is reused only after its actual prior job and
                    // input retire; no additional configurable quota exists.
                    N::SealRootRead { activation, .. }
                    | N::FinishResources { activation }
                    | N::AbandonResources { activation } => {
                        a = Some(*activation);
                        2
                    }
                    N::RecordTerminalCut { activation, .. } => {
                        a = Some(*activation);
                        3
                    }
                    N::RecordStreamingSuccess { activation } => {
                        a = Some(*activation);
                        4
                    }
                    N::RecordComputationReady { cut } => {
                        a = Some(cut.activation);
                        5
                    }
                    N::RetirePreparation => {
                        global = true;
                        7
                    }
                },
                E::Relay(effect) => match effect {
                    R::Start { activation } => {
                        a = Some(*activation);
                        6
                    }
                    R::Stop { activation } => {
                        a = Some(*activation);
                        7
                    }
                    R::Reply { activation, .. } => {
                        a = Some(*activation);
                        8
                    }
                },
                E::Consumer(effect) => match effect {
                    C::WriteSchema { activation } => {
                        a = Some(*activation);
                        9
                    }
                    C::ReserveEndSlot { activation } => {
                        a = Some(*activation);
                        10
                    }
                    C::EnqueueEnd { activation } => {
                        a = Some(*activation);
                        11
                    }
                    C::PublishAttemptFailure { activation, .. } => {
                        a = Some(*activation);
                        12
                    }
                    C::ExposeOutput { .. } => {
                        global = true;
                        0
                    }
                    C::PublishFailure(_) => {
                        global = true;
                        1
                    }
                    C::PublishCompletion => {
                        global = true;
                        2
                    }
                    C::InternalReply { .. } => {
                        global = true;
                        3
                    }
                    C::PublishReady { .. } => {
                        global = true;
                        4
                    }
                    C::PublishDiagnostics { .. } => {
                        global = true;
                        5
                    }
                    C::PublishConvergence { .. } => {
                        global = true;
                        6
                    }
                },
                E::Governance(effect) => match effect {
                    G::RegisterObligation { activation } => {
                        a = Some(*activation);
                        13
                    }
                    G::ResolveObligation { activation } | G::EndRemoteTracking { activation } => {
                        a = Some(*activation);
                        14
                    }
                    G::ReleaseExecutionStage => {
                        global = true;
                        8
                    }
                    G::RequestShutdownCancellation | G::RequestClientCancellation => {
                        global = true;
                        9
                    }
                    G::CompleteWorkOwner => {
                        global = true;
                        10
                    }
                },
                E::AttemptPort(message) => {
                    a = Some(message.activation);
                    15
                }
                E::AttemptLifecycleDiagnostic(d) => {
                    a = Some(d.activation);
                    16
                }
                E::SnapshotReply { .. } => {
                    global = true;
                    11
                }
                E::RegistryJoinReply { .. } => {
                    global = true;
                    12
                }
                E::Retirable => {
                    global = true;
                    13
                }
                E::SupervisionFailed(_) => {
                    global = true;
                    11
                }
            },
        };
        if global {
            return (n < EXECUTION_PURPOSES).then_some(ATTEMPT_PURPOSES + n);
        }
        self.activation(a?)?;
        (n < ATTEMPT_PURPOSES).then_some(n)
    }
}
