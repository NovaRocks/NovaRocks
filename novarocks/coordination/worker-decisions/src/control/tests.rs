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

//! Exercise the real Core directory lifecycle and its sparse member index.
//! Admission is a pure fixture; no host exit or runtime fee is inferred here.

use super::{
    ControlConfig, ControlCore, ControlEffect, ControlInput, ControlReplyBody, ControlStep,
};
use crate::{
    control::HeaderFacts,
    creation::{AdmissionNeed, AdmissionPort, AdmissionRefusal, PayloadId, RequestReplyTag},
    participation::HeaderDecision,
    retention::MonotonicInstant,
};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_execution_types::{
    ContentFingerprint, CredentialDomainId, CredentialEpoch, OperationOutcome, ParticipationRef,
    ParticipationState, TaskOperationId,
};
use std::num::NonZeroU64;
use std::time::Duration;

fn at(seconds: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(seconds))
}
fn bytes(value: u64) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&value.to_be_bytes());
    bytes[6] = 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes
}
fn participation(coordinator: u64, query: u64) -> ParticipationRef {
    ParticipationRef::new(
        QueryExecutionId::new(
            QueryId::new(
                i64::try_from(7000 + query).unwrap(),
                i64::try_from(8000 + query).unwrap(),
            ),
            AttemptId::new(1).unwrap(),
        )
        .unwrap(),
        CoordinatorProcessId::try_from_bytes(bytes(coordinator)).unwrap(),
        WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
    )
}
fn semantics() -> HeaderFacts {
    HeaderFacts {
        requires_task_catalogs: false,
        catalog: ContentFingerprint::from_bytes([1; 16]),
        shared_filter: ContentFingerprint::from_bytes([2; 16]),
        identity: novarocks_execution_types::operation_identity_fingerprint(
            &novarocks_execution_types::OperationIdentity::Background,
        ),
        query_options: ContentFingerprint::from_bytes([3; 16]),
        credential_domain_id: CredentialDomainId::new(1),
        credential_epoch: CredentialEpoch::new(1).unwrap(),
    }
}
#[derive(Default)]
struct AdmissionStub {
    calls: usize,
    next: u64,
}
impl AdmissionPort for AdmissionStub {
    fn try_reserve(&mut self, _: AdmissionNeed) -> Result<NonZeroU64, AdmissionRefusal> {
        self.calls += 1;
        self.next += 1;
        Ok(NonZeroU64::new(self.next).unwrap())
    }
}
struct Fixture {
    core: ControlCore,
    capacity: AdmissionStub,
    now: u64,
    next: u64,
}
impl Fixture {
    fn new() -> Self {
        Self {
            core: ControlCore::new(
                participation(1, 1).worker_process_id(),
                ControlConfig {
                    info_max_age: Duration::from_secs(120),
                },
                at(0),
            )
            .unwrap(),
            capacity: AdmissionStub::default(),
            now: 0,
            next: 1,
        }
    }
    fn request(&mut self) -> RequestReplyTag {
        let id = self.next;
        self.next += 1;
        RequestReplyTag {
            token: NonZeroU64::new(id).unwrap(),
            operation: TaskOperationId::try_from_bytes(bytes(id)).unwrap(),
            deadline: at(self.now + 100),
        }
    }
    fn event(&mut self, input: ControlInput) -> ControlStep {
        self.core
            .handle(at(self.now), input, &mut self.capacity)
            .unwrap()
    }
    fn activate(&mut self, participation: ParticipationRef) {
        let request = self.request();
        let step = self
            .core
            .handle_request(
                at(self.now),
                request,
                ControlInput::CreationHeader {
                    request: request.operation,
                    participation,

                    payload: PayloadId(request.token.get()),
                    semantics: semantics(),
                    generation: NonZeroU64::new(1).unwrap(),
                },
                &mut self.capacity,
            )
            .unwrap();
        assert!(step.effects.iter().any(|effect| matches!(
            effect, ControlEffect::Materialize { participation: original, .. } if *original == participation
        )));
        assert_eq!(
            self.core.route(participation),
            ParticipationState::Establishing
        );
        let decided = self.event(ControlInput::HeaderDecided {
            participation,
            decision: HeaderDecision {
                state: ParticipationState::Active,
                outcome: Ok(OperationOutcome::Accepted),
                acknowledgement: Some(crate::participation::ParticipationAcknowledgement {
                    outcome: OperationOutcome::Accepted,
                    receipt: std::sync::Arc::new(
                        novarocks_execution_types::ParticipationReceipt::new(
                            participation,
                            ParticipationState::Active,
                        ),
                    ),
                    termination_cause: None,
                }),
                decided_at: at(self.now),
            },
        });
        assert_eq!(decided.requests.len(), 1);
        assert_eq!(decided.requests[0].request, request);
        assert_eq!(self.core.route(participation), ParticipationState::Active);
    }
    fn remove(&mut self, participation: ParticipationRef) {
        let close_epoch = NonZeroU64::new(3).unwrap();
        let retired = self.event(ControlInput::ExecutionRetired {
            participation,
            retirement: close_epoch,
        });
        assert_eq!(
            retired
                .effects
                .iter()
                .filter(|effect| matches!(effect, ControlEffect::RetireReservation(_)))
                .count(),
            1
        );
        assert_eq!(
            self.core.route(participation),
            ParticipationState::TerminalRetained
        );
        // The explicit fact models the original Participation timer; Root does not
        // manufacture H from a second TTL. No Backend exit is claimed here.
        self.now += 120;
        let due = self.event(ControlInput::ParticipationExpired {
            participation,
            retirement: close_epoch,
        });
        assert!(due.effects.iter().any(|effect| matches!(
            effect, ControlEffect::RemoveHost { participation: original } if *original == participation
        )));
        let removed = self.event(ControlInput::HostRemoved { participation });
        let [
            ControlEffect::Route {
                participation: original,
                state: ParticipationState::Gone,
                generation,
            },
        ] = removed.effects.as_slice()
        else {
            panic!("removal closes the original host route exactly once");
        };
        assert_eq!(*original, participation);
        assert!(
            matches!(retired.effects.first(),Some(ControlEffect::Route { participation:old,state:ParticipationState::TerminalRetained,generation:old_generation }) if old==original && old_generation==generation)
        );

        assert!(
            !removed
                .effects
                .iter()
                .any(|effect| matches!(effect, ControlEffect::RetireReservation(_)))
        );
        assert_eq!(self.core.route(participation), ParticipationState::Absent);
    }
}

#[test]
fn sequential_coordinator_churn_reclaims_actual_member_rows_after_participation_expiry() {
    let mut f = Fixture::new();
    for query in 1..=64 {
        let participation = participation(10 + query, query);
        f.activate(participation);
        assert_eq!(f.core.coordinator_members.len(), 1);
        assert_eq!(f.core.directory.len(), 1);
        f.remove(participation);
        assert!(f.core.coordinator_members.is_empty());
        assert!(f.core.directory.is_empty());
        assert!(f.core.owners.is_empty());
        assert!(f.core.fenced.is_empty());
    }
    assert_eq!(f.capacity.calls, 64);
}

#[test]
fn removing_one_member_preserves_its_live_sibling_and_last_removal_keeps_the_permanent_fence() {
    let mut f = Fixture::new();
    let first = participation(3, 1);
    let second = participation(3, 2);
    f.activate(first);
    f.activate(second);
    assert_eq!(f.core.coordinator_members.len(), 1);
    assert_eq!(
        f.core.coordinator_members[&first.coordinator_process_id()].len(),
        2
    );
    f.remove(first);
    assert_eq!(f.core.coordinator_members.len(), 1);
    let remaining = &f.core.coordinator_members[&first.coordinator_process_id()];
    assert_eq!(remaining.len(), 1);
    assert!(remaining.contains(&second));
    assert!(!remaining.contains(&first));
    let effects = f
        .event(ControlInput::FenceCoordinator {
            coordinator: first.coordinator_process_id(),
        })
        .effects;
    assert_eq!(
        effects
            .iter()
            .filter(|effect| matches!(effect,
                ControlEffect::AbortParticipation { participation, .. } if *participation == second
            ))
            .count(),
        1
    );
    assert_eq!(f.core.route(second), ParticipationState::Aborting);
    f.remove(second);
    assert!(f.core.coordinator_members.is_empty());
    assert!(f.core.fenced.contains(&first.coordinator_process_id()));
    let calls = f.capacity.calls;
    let req = f.request();
    let refused = f
        .core
        .handle_request(
            at(f.now),
            req,
            ControlInput::CreationHeader {
                request: req.operation,
                participation: participation(3, 3),
                payload: PayloadId(1),
                generation: NonZeroU64::MIN,
                semantics: semantics(),
            },
            &mut f.capacity,
        )
        .unwrap();
    assert!(matches!(
        &refused.requests[0].body,
        ControlReplyBody::Verdict(crate::participation::RequestResult::Outcome(
            OperationOutcome::Gone
        ))
    ));
    assert_eq!(f.capacity.calls, calls);
    assert!(f.core.coordinator_members.is_empty());
}
