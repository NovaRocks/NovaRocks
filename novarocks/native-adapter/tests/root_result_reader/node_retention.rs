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

//! The approved Node retention property, using the existing real Node fixture.

use super::*;

fn retire_empty_participation(fixture: &Fixture, ordinal: i64) {
    let participation = ParticipationRef::new(
        QueryExecutionId::new(QueryId::new(32200, ordinal), AttemptId::new(1).unwrap()).unwrap(),
        fixture.participation.coordinator_process_id(),
        fixture.participation.worker_process_id(),
    );
    let ticket = AdmissionTicketId::try_from_bytes(
        novarocks_execution_types::testkit::task_operation_id().to_bytes(),
    )
    .unwrap();
    let lease = LeaseValidFor::new(Duration::from_secs(10)).unwrap();
    let acquired = await_original(fixture.control.acquire(
        AcquireParticipationAdmissionTicket::new(
            novarocks_execution_types::testkit::task_operation_id(),
            participation,
            lease,
            fixture.control.admission_epoch_capability(),
        ),
        ticket,
        deadline(&fixture.control),
    ))
    .unwrap();
    assert!(matches!(
        acquired.body(),
        WorkerControlReplyBody::Admission(Ok(_))
    ));
    drop(acquired);
    let established = await_original(fixture.control.establish(
        EstablishParticipation::new(
            novarocks_execution_types::testkit::task_operation_id(),
            participation,
            ticket,
            Arc::new(Content),
            Arc::new(Content),
            Arc::new(Content),
            CredentialUpdate::new(
                CredentialDomainId::new(1),
                CredentialEpoch::FIRST,
                Arc::new(Secret),
            ),
            lease,
            novarocks_execution_types::OperationIdentity::Background,
        ),
        deadline(&fixture.control),
    ))
    .unwrap();
    assert!(
        matches!(established.body(), WorkerControlReplyBody::Participation(ack)
        if ack.outcome == OperationOutcome::Accepted)
    );
    drop(established);
    release_empty_participation(fixture, participation);
}

fn release_empty_participation(fixture: &Fixture, participation: ParticipationRef) {
    let quiesced = await_original(fixture.control.quiesce(
        QuiesceParticipation::new(
            novarocks_execution_types::testkit::task_operation_id(),
            participation,
        ),
        deadline(&fixture.control),
    ))
    .unwrap();
    assert!(matches!(
        quiesced.body(),
        WorkerParticipationReplyBody::Quiesce {
            outcome: OperationOutcome::Accepted,
            ..
        }
    ));
    drop(quiesced);
    let released = await_original(fixture.control.release(
        ReleaseParticipation::new(
            novarocks_execution_types::testkit::task_operation_id(),
            participation,
        ),
        deadline(&fixture.control),
    ))
    .unwrap();
    assert!(matches!(
        released.body(),
        WorkerParticipationReplyBody::Release {
            state: ParticipationState::TerminalRetained,
            ..
        }
    ));
    drop(released);
    // Serial caller admission waits for the actual preceding request retirement,
    // so this property exercises cold records rather than request saturation.
    wait_until(|| fixture.control.metrics_snapshot().requests == 0);
}

#[test]
fn three_thousand_compact_participations_expire_and_cold_shutdown_does_not_wait_for_the_horizon() {
    // No Task/Root is installed. All participation materialization, request custody,
    // release, compaction, timer delivery and forget jobs use the actual Node.
    let fixture = Fixture::uninstalled(false, None);
    let original_now = fixture.control.now();
    release_empty_participation(&fixture, fixture.participation);
    for ordinal in 1..=3_000 {
        retire_empty_participation(&fixture, ordinal);
    }
    wait_until(|| {
        fixture
            .control
            .try_protocol_retention_snapshot()
            .is_some_and(|snapshot| snapshot.participations.compact_participations == 3_001)
    });
    assert_eq!(fixture.control.now(), original_now);
    assert_eq!(fixture.control.metrics_snapshot().participations, 3_001);
    // Include the original fixture participation in the same compact population;
    // none of these records may retain execution custody or task slots.
    wait_until(|| {
        fixture
            .control
            .try_execution_quiescence_snapshot()
            .is_some_and(|snapshot| {
                snapshot.participations_with_execution_custody == 0 && snapshot.requests == 0
            })
    });
    assert_eq!(fixture.control.metrics_snapshot().active_tasks, 0);
    assert_eq!(fixture.control.metrics_snapshot().preparing_tasks, 0);
    fixture
        .clock
        .advance(RequestHorizon::DEFAULT.total() + Duration::from_millis(1));
    fixture
        .node
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .notify_clock_changed();
    wait_until(|| fixture.control.metrics_snapshot().participations == 0);
    wait_until(|| {
        fixture
            .control
            .try_protocol_retention_snapshot()
            .is_some_and(|snapshot| {
                snapshot.participations.compact_participations == 0
                    && snapshot.admission.ticket_records == 0
            })
    });
    // A fresh cold population must drain without advancing this same clock.
    for ordinal in 3_001..=3_032 {
        retire_empty_participation(&fixture, ordinal);
    }
    wait_until(|| {
        fixture
            .control
            .try_protocol_retention_snapshot()
            .is_some_and(|snapshot| snapshot.participations.compact_participations == 32)
    });
    let control = fixture.control.clone();
    let before_shutdown = control.now();
    drop(fixture); // The existing fixture joins the original Node and pools.
    assert_eq!(control.now(), before_shutdown);
    assert_eq!(control.metrics_snapshot().participations, 0);
}

#[cfg(novarocks_dev_controls)]
#[test]
fn retained_owner_panic_forgets_the_original_participation_at_its_original_horizon() {
    let fixture = Fixture::uninstalled(false, None);
    let participation = fixture.participation;
    let t0 = fixture.control.now();
    let horizon = RequestHorizon::DEFAULT.total();

    let quiescent_census = |records| {
        let mut census = None;
        wait_until(|| {
            census = fixture
                .control
                .try_execution_quiescence_snapshot()
                .filter(|snapshot| {
                    snapshot.participation_records == records
                        && snapshot.participations_with_execution_custody == 0
                        && snapshot.requests == 0
                        && snapshot.active_tasks == 0
                        && snapshot.preparing_tasks == 0
                });
            census.is_some()
        });
        census.expect("available Node census")
    };
    let advance = |delta| {
        fixture.clock.advance(delta);
        fixture
            .node
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .notify_clock_changed();
    };

    release_empty_participation(&fixture, participation);
    wait_until(|| {
        fixture
            .control
            .try_protocol_retention_snapshot()
            .is_some_and(|snapshot| {
                snapshot.participations.compact_participations == 1
                    && snapshot.participations.failed_custodians == 0
            })
    });
    let retained = quiescent_census(1);
    assert_eq!(fixture.control.now(), t0);
    eprintln!("{participation:?} retired at {t0:?} with horizon {horizon:?}: {retained:?}");

    let halfway = horizon / 2;
    advance(halfway);
    assert_eq!(fixture.control.now(), t0.saturating_add(halfway));
    let operation = novarocks_execution_types::testkit::task_operation_id();
    let failed = await_original(fixture.control.renew_with_participation_owner_panic(
        RenewParticipationLease::new(
            operation,
            participation,
            LeaseSequence::new(1),
            LeaseValidFor::new(Duration::from_secs(10)).unwrap(),
        ),
        deadline(&fixture.control),
    ))
    .expect("original Renew returns a reply");
    assert_eq!(failed.operation(), operation);
    assert!(matches!(
        failed.body(),
        WorkerParticipationReplyBody::Verdict(novarocks_worker::WorkerRequestResult::Outcome(
            OperationOutcome::OwnerFailed
        ))
    ));
    assert_eq!(fixture.control.now(), t0.saturating_add(halfway));
    eprintln!("{participation:?} Renew {operation:?} delivered OwnerFailed at T0 + {halfway:?}");
    drop(failed);
    // The already-cold owner uses process Cleanup. Execution quiescence
    // observes both the original request and the active failure owner.
    let retired_renew = quiescent_census(1);
    assert_eq!(fixture.control.now(), t0.saturating_add(halfway));
    eprintln!(
        "{participation:?} Renew {operation:?} retired at T0 + {halfway:?}: {retired_renew:?}"
    );

    let tick = Duration::from_nanos(1);
    let before_expiry = horizon - tick;
    advance(before_expiry - halfway);
    let before_expiry_at = t0.saturating_add(before_expiry);
    assert_eq!(fixture.control.now(), before_expiry_at);
    let before_expiry_tick = u64::try_from(before_expiry_at.since_origin().as_nanos()).unwrap();
    wait_until(|| {
        fixture
            .control
            .try_control_plane_snapshot()
            .is_some_and(|snapshot| {
                snapshot.workers.iter().any(|worker| {
                    worker
                        .timer
                        .is_some_and(|timer| timer.observed_at.0 == before_expiry_tick)
                })
            })
    });
    let pre_expiry = quiescent_census(1);
    eprintln!("{participation:?} retained at T0 + {before_expiry:?}: {pre_expiry:?}");

    advance(tick);
    let expiry_at = t0.saturating_add(horizon);
    assert_eq!(fixture.control.now(), expiry_at);
    let expired = quiescent_census(0);
    assert_eq!(fixture.control.now(), expiry_at);
    eprintln!("{participation:?} forgotten before shutdown at T0 + {horizon:?}: {expired:?}");

    let control = fixture.control.clone();
    drop(fixture); // Joins the original Node and its owned pools.
    assert_eq!(control.now(), expiry_at);
    assert_eq!(control.metrics_snapshot().participations, 0);
    eprintln!("Node joined at {expiry_at:?} after forgetting {participation:?}");
}
