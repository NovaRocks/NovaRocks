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

use super::*;

fn sequence(n: u64) -> ExchangeUnitSequence {
    ExchangeUnitSequence::try_new(n).unwrap()
}

fn demand(n: u64) -> ExchangeUnitDemand {
    ExchangeUnitDemand {
        sequence: sequence(n),
        wire_bytes: 7,
    }
}

fn unit(n: u64, end_after_unit: bool) -> ExchangeUnitItem {
    ExchangeUnitItem::Unit {
        demand: demand(n),
        end_after_unit,
    }
}

fn grant(receipt: &mut ExchangeStreamReceiverState, n: u64) {
    assert_eq!(
        receipt.register_demand(demand(n), 64).unwrap(),
        ExchangeDemandOutcome::Registered
    );
    if let Some(request) = receipt.grant_storage_request(0).unwrap() {
        receipt.install_grant_storage(request.try_allocate().unwrap());
    }
    assert_eq!(receipt.grant_next().unwrap(), Some(demand(n)));
}

fn begin_preparation(
    receipt: &mut ExchangeStreamReceiverState,
    n: u64,
    end: bool,
) -> ExchangeCustodyObligation {
    match receipt.begin_admission(unit(n, end)).unwrap() {
        ExchangeAdmissionStart::Prepare(token) => token,
        other => panic!("expected a unique custody obligation, got {other:?}"),
    }
}

#[test]
fn early_last_unit_and_end_wait_for_the_missing_data_prefix() {
    let mut receipt = ExchangeStreamReceiverState::try_new(2).unwrap();
    grant(&mut receipt, 1);
    grant(&mut receipt, 2);
    let second = begin_preparation(&mut receipt, 2, true);
    assert_eq!(receipt.observed_end(), Some(sequence(3)));
    receipt.commit_custody(second).unwrap();
    assert_eq!(receipt.facts().custody_through, 0);
    assert_eq!(
        receipt.hand_off(sequence(2)),
        Err(ExchangeReceiptError::HandoffGap)
    );

    let first = begin_preparation(&mut receipt, 1, false);
    receipt.commit_custody(first).unwrap();
    assert_eq!(receipt.facts().custody_through, 3);
    assert_eq!(receipt.occupied_positions(), 2);
    assert_eq!(receipt.handed_off_through(), 0);
    assert_eq!(receipt.hand_off(sequence(1)).unwrap(), demand(1));
    assert_eq!(receipt.hand_off(sequence(2)).unwrap(), demand(2));
    assert_eq!(receipt.handed_off_through(), 2);
    receipt.complete_input_consumption().unwrap();
    receipt.complete_input_consumption().unwrap();
    receipt
        .close_receiver(ExchangeUnitCloseDisposition::Consumed {
            final_sequence: sequence(3),
        })
        .unwrap();
    assert_eq!(receipt.occupied_positions(), 0);
}

#[test]
fn standalone_early_end_and_combined_end_are_the_same_boundary() {
    let mut receipt = ExchangeStreamReceiverState::try_new(1).unwrap();
    grant(&mut receipt, 1);
    assert_eq!(
        receipt
            .begin_admission(ExchangeUnitItem::End(sequence(2)))
            .unwrap(),
        ExchangeAdmissionStart::Observed(ExchangeAdmissionVerdict::Applied)
    );
    assert_eq!(receipt.facts().custody_through, 0);
    let first = begin_preparation(&mut receipt, 1, true);
    receipt.commit_custody(first).unwrap();
    assert_eq!(receipt.facts().custody_through, 2);
    assert_eq!(
        receipt
            .begin_admission(ExchangeUnitItem::End(sequence(2)))
            .unwrap(),
        ExchangeAdmissionStart::Observed(ExchangeAdmissionVerdict::Idempotent)
    );
    assert_eq!(
        receipt.begin_admission(ExchangeUnitItem::End(sequence(3))),
        Err(ExchangeReceiptError::EndConflict)
    );
    assert_eq!(
        receipt.begin_admission(unit(2, false)),
        Err(ExchangeReceiptError::EndConflict)
    );
}

#[test]
fn in_progress_replay_observes_facts_without_a_second_custody_obligation() {
    let mut receipt = ExchangeStreamReceiverState::try_new(1).unwrap();
    grant(&mut receipt, 1);
    let original = begin_preparation(&mut receipt, 1, true);
    for _ in 0..3 {
        assert_eq!(
            receipt.begin_admission(unit(1, true)).unwrap(),
            ExchangeAdmissionStart::Observed(ExchangeAdmissionVerdict::Idempotent)
        );
        assert_eq!(receipt.preparing_positions(), 1);
        assert_eq!(receipt.facts().custody_through, 0);
    }
    receipt.commit_custody(original).unwrap();
    assert_eq!(receipt.facts().custody_through, 2);
    assert_eq!(receipt.preparing_positions(), 0);
    assert_eq!(receipt.occupied_positions(), 1);
}

#[test]
fn work_rejection_keeps_accepted_replays_and_fences_every_new_preparation() {
    let mut receipt = ExchangeStreamReceiverState::try_new(3).unwrap();
    grant(&mut receipt, 1);
    grant(&mut receipt, 2);
    grant(&mut receipt, 3);
    let rejected = begin_preparation(&mut receipt, 1, false);
    let accepted = begin_preparation(&mut receipt, 2, false);
    receipt.commit_custody(accepted).unwrap();

    receipt.seal_admission();
    receipt.reject_custody(rejected).unwrap();
    assert_eq!(receipt.occupied_positions(), 2);
    assert_eq!(receipt.preparing_positions(), 0);
    assert_eq!(receipt.facts().custody_through, 0);
    assert_eq!(
        receipt.begin_admission(unit(1, false)).unwrap(),
        ExchangeAdmissionStart::Rejected
    );
    assert_eq!(
        receipt.begin_admission(unit(1, true)),
        Err(ExchangeReceiptError::UnitConflict)
    );
    assert_eq!(
        receipt.begin_admission(unit(2, false)).unwrap(),
        ExchangeAdmissionStart::Observed(ExchangeAdmissionVerdict::Idempotent)
    );
    assert_eq!(
        receipt.begin_admission(unit(3, false)).unwrap(),
        ExchangeAdmissionStart::Closed
    );
    assert_eq!(
        receipt.begin_admission(unit(4, false)),
        Err(ExchangeReceiptError::MissingGrant)
    );
    assert_eq!(
        receipt
            .begin_admission(ExchangeUnitItem::End(sequence(4)))
            .unwrap(),
        ExchangeAdmissionStart::Observed(ExchangeAdmissionVerdict::Applied)
    );
    assert_eq!(receipt.observed_end(), Some(sequence(4)));
    assert_eq!(receipt.facts().custody_through, 0);
    assert_eq!(receipt.grant_next().unwrap(), None);
    assert_eq!(receipt.occupied_positions(), 2);

    assert_eq!(receipt.stop_sender(), vec![demand(3)]);
    assert_eq!(
        receipt.begin_admission(unit(1, false)).unwrap(),
        ExchangeAdmissionStart::Closed
    );
    assert!(receipt.facts().sender_stopped);
    assert_eq!(receipt.occupied_positions(), 1);
}

#[test]
fn sender_stop_fences_late_demand_and_data_while_the_receiver_is_live() {
    let mut receipt = ExchangeStreamReceiverState::try_new(2).unwrap();
    grant(&mut receipt, 1);
    assert_eq!(receipt.stop_sender(), vec![demand(1)]);
    assert!(receipt.facts().sender_stopped);
    assert_eq!(receipt.facts().receiver_closed, None);
    assert_eq!(receipt.facts().granted_through, 1);
    assert_eq!(receipt.occupied_positions(), 0);
    assert_eq!(
        receipt.register_demand(demand(1), 64).unwrap(),
        ExchangeDemandOutcome::Closed
    );
    assert_eq!(
        receipt.register_demand(demand(2), 64).unwrap(),
        ExchangeDemandOutcome::Closed
    );
    assert_eq!(
        receipt.begin_admission(unit(1, true)).unwrap(),
        ExchangeAdmissionStart::Closed
    );
    assert_eq!(receipt.grant_next().unwrap(), None);
    assert!(receipt.stop_sender().is_empty());
    assert_eq!(receipt.facts().custody_through, 0);
    assert_eq!(receipt.handed_off_through(), 0);
    assert_eq!(
        receipt.complete_input_consumption(),
        Err(ExchangeReceiptError::InputNotConsumed)
    );
}

#[test]
fn sender_stop_does_not_revoke_an_existing_custody_obligation() {
    let mut receipt = ExchangeStreamReceiverState::try_new(2).unwrap();
    grant(&mut receipt, 1);
    grant(&mut receipt, 2);
    let original = begin_preparation(&mut receipt, 1, false);
    assert_eq!(receipt.stop_sender(), vec![demand(2)]);
    assert_eq!(receipt.occupied_positions(), 1);
    assert_eq!(
        receipt.commit_custody(original).unwrap(),
        ExchangeCustodyCommit::Committed
    );
    assert_eq!(receipt.facts().custody_through, 1);
    receipt.hand_off(sequence(1)).unwrap();
    assert_eq!(receipt.occupied_positions(), 0);
    assert_eq!(
        receipt.complete_input_consumption(),
        Err(ExchangeReceiptError::InputNotConsumed)
    );
}

#[test]
fn receiver_close_pins_storage_preparation_and_never_manufactures_consumption() {
    let mut receipt = ExchangeStreamReceiverState::try_new(2).unwrap();
    grant(&mut receipt, 1);
    grant(&mut receipt, 2);
    let original = begin_preparation(&mut receipt, 1, false);
    assert_eq!(
        receipt
            .close_receiver(ExchangeUnitCloseDisposition::Withdrawn)
            .unwrap(),
        vec![demand(2)]
    );
    assert_eq!(receipt.occupied_positions(), 1);
    assert_eq!(receipt.preparing_positions(), 1);
    assert!(receipt.take_finished_replay_storage().is_none());
    assert_eq!(receipt.facts().custody_through, 0);
    assert_eq!(receipt.handed_off_through(), 0);
    assert_eq!(
        receipt.commit_custody(original).unwrap(),
        ExchangeCustodyCommit::Discarded
    );
    assert_eq!(receipt.occupied_positions(), 0);
    assert_eq!(receipt.facts().custody_through, 0);
    assert!(receipt.take_finished_replay_storage().is_some());
    assert!(receipt.take_finished_replay_storage().is_none());
    assert!(
        receipt
            .close_receiver(ExchangeUnitCloseDisposition::Withdrawn)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn oversized_or_conflicting_demand_cannot_consume_a_position() {
    let mut receipt = ExchangeStreamReceiverState::try_new(1).unwrap();
    assert_eq!(
        receipt.register_demand(demand(1), 6),
        Err(ExchangeReceiptError::UnitTooLarge {
            requested: 7,
            limit: 6
        })
    );
    assert_eq!(receipt.pending_demand(), None);
    assert_eq!(receipt.occupied_positions(), 0);
    assert_eq!(
        receipt.register_demand(demand(2), 64),
        Err(ExchangeReceiptError::DemandGap)
    );
    grant(&mut receipt, 1);
    assert_eq!(
        receipt.register_demand(demand(1), 64).unwrap(),
        ExchangeDemandOutcome::Idempotent
    );
    receipt.register_demand(demand(2), 64).unwrap();
    assert_eq!(
        receipt.grant_next(),
        Err(ExchangeReceiptError::PositionLimit)
    );
    assert_eq!(receipt.pending_demand(), Some(demand(2)));
    assert_eq!(
        receipt.begin_admission(unit(2, false)),
        Err(ExchangeReceiptError::MissingGrant)
    );
    let first = begin_preparation(&mut receipt, 1, false);
    receipt.commit_custody(first).unwrap();
    receipt.hand_off(sequence(1)).unwrap();
    assert_eq!(receipt.grant_next().unwrap(), Some(demand(2)));
}

#[test]
fn claim_reuses_one_position_but_retains_replay_evidence_until_publication() {
    let mut receipt = ExchangeStreamReceiverState::try_new(1).unwrap();
    grant(&mut receipt, 1);
    let first = begin_preparation(&mut receipt, 1, false);
    receipt.commit_custody(first).unwrap();
    assert_eq!(
        receipt.hand_off_through(sequence(1)),
        Err(ExchangeReceiptError::NotAdmitted)
    );
    assert_eq!(receipt.claim_next(sequence(1)).unwrap(), demand(1));
    assert_eq!(receipt.occupied_positions(), 0);
    assert_eq!(receipt.handed_off_through(), 0);
    assert_eq!(receipt.claimed_through(), 1);
    grant(&mut receipt, 2);
    let second = begin_preparation(&mut receipt, 2, true);
    receipt.commit_custody(second).unwrap();
    assert_eq!(receipt.claim_next(sequence(2)).unwrap(), demand(2));
    assert_eq!(receipt.occupied_positions(), 0);
    assert_eq!(receipt.facts().custody_through, 3);
    assert_eq!(receipt.handed_off_through(), 0);
    assert_eq!(
        receipt.outstanding_demands().collect::<Vec<_>>(),
        vec![demand(1), demand(2)]
    );

    assert_eq!(
        receipt.begin_admission(unit(1, false)).unwrap(),
        ExchangeAdmissionStart::Observed(ExchangeAdmissionVerdict::Idempotent)
    );
    assert_eq!(
        receipt.begin_admission(unit(1, true)),
        Err(ExchangeReceiptError::UnitConflict)
    );
    let changed_demand = ExchangeUnitDemand {
        wire_bytes: 9,
        ..demand(1)
    };
    assert_eq!(
        receipt.begin_admission(ExchangeUnitItem::Unit {
            demand: changed_demand,
            end_after_unit: false,
        }),
        Err(ExchangeReceiptError::UnitConflict)
    );
    assert_eq!(
        receipt.complete_input_consumption(),
        Err(ExchangeReceiptError::InputNotConsumed)
    );

    receipt.hand_off_through(sequence(2)).unwrap();
    assert_eq!(receipt.handed_off_through(), 2);
    assert_eq!(receipt.outstanding_demands().next(), None);
    assert!(receipt.take_finished_replay_storage().is_none());
    assert_eq!(
        receipt.hand_off_through(sequence(2)),
        Err(ExchangeReceiptError::HandoffGap)
    );
    receipt.complete_input_consumption().unwrap();
    assert_eq!(receipt.handed_off_through(), 3);
    assert_eq!(receipt.claimed_through(), 2);
    let finished = receipt.facts();
    assert!(receipt.take_finished_replay_storage().is_some());
    assert!(receipt.take_finished_replay_storage().is_none());
    assert_eq!(receipt.facts(), finished);
    assert_eq!(
        receipt.begin_admission(unit(2, true)).unwrap(),
        ExchangeAdmissionStart::Observed(ExchangeAdmissionVerdict::Idempotent)
    );
    receipt.complete_input_consumption().unwrap();
}

#[test]
fn grant_prepares_new_replay_backing_before_changing_any_facts() {
    let mut receipt = ExchangeStreamReceiverState::try_new(1).unwrap();
    let attributed = receipt.grant_storage_request(512).unwrap().unwrap();
    assert!(attributed.layout().size() >= 512);
    assert_eq!(
        receipt.grant_storage_request(usize::MAX),
        Err(ExchangeReceiptError::RecordStorageLayout),
    );
    grant(&mut receipt, 1);
    let first = begin_preparation(&mut receipt, 1, false);
    receipt.commit_custody(first).unwrap();
    receipt.claim_next(sequence(1)).unwrap();
    receipt.register_demand(demand(2), 64).unwrap();

    let before = receipt.facts();
    let request = receipt.grant_storage_request(0).unwrap().unwrap();
    let prepared = request.try_allocate().unwrap();
    assert_eq!(
        receipt.grant_next(),
        Err(ExchangeReceiptError::RecordStorageNotPrepared),
    );
    assert_eq!(receipt.facts(), before);
    assert_eq!(receipt.pending_demand(), Some(demand(2)));
    let displaced = receipt.install_grant_storage(prepared);
    assert_eq!(displaced.records.capacity(), 1);
    assert!(displaced.records.is_empty());
    assert_eq!(receipt.grant_storage_request(0).unwrap(), None);
    assert_eq!(receipt.grant_next().unwrap(), Some(demand(2)));
    assert_eq!(
        receipt.outstanding_demands().collect::<Vec<_>>(),
        vec![demand(1), demand(2)],
    );
    assert_eq!(
        receipt.begin_admission(unit(1, true)),
        Err(ExchangeReceiptError::UnitConflict),
    );
    receipt.hand_off_through(sequence(1)).unwrap();
    assert_eq!(receipt.grant_storage_request(0).unwrap(), None);
}

#[test]
fn withdrawal_does_not_return_claimed_positions_or_author_consumption() {
    let mut receipt = ExchangeStreamReceiverState::try_new(1).unwrap();
    grant(&mut receipt, 1);
    let first = begin_preparation(&mut receipt, 1, false);
    receipt.commit_custody(first).unwrap();
    receipt.claim_next(sequence(1)).unwrap();
    grant(&mut receipt, 2);
    let second = begin_preparation(&mut receipt, 2, true);
    receipt.commit_custody(second).unwrap();

    assert_eq!(
        receipt.close_receiver(ExchangeUnitCloseDisposition::Consumed {
            final_sequence: sequence(3),
        }),
        Err(ExchangeReceiptError::InputNotConsumed)
    );
    assert_eq!(
        receipt
            .close_receiver(ExchangeUnitCloseDisposition::Withdrawn)
            .unwrap(),
        vec![demand(2)]
    );
    assert_eq!(receipt.occupied_positions(), 0);
    assert_eq!(receipt.claimed_through(), 1);
    assert_eq!(receipt.handed_off_through(), 0);
    assert_eq!(receipt.facts().custody_through, 3);
    assert_eq!(
        receipt.hand_off_through(sequence(1)),
        Err(ExchangeReceiptError::HandoffGap)
    );
    assert_eq!(
        receipt.complete_input_consumption(),
        Err(ExchangeReceiptError::InputNotConsumed)
    );
}

#[test]
fn replay_after_handoff_cannot_author_end() {
    let mut receipt = ExchangeStreamReceiverState::try_new(1).unwrap();
    grant(&mut receipt, 1);
    let first = begin_preparation(&mut receipt, 1, false);
    receipt.commit_custody(first).unwrap();
    receipt.claim_next(sequence(1)).unwrap();
    receipt.hand_off_through(sequence(1)).unwrap();
    assert_eq!(
        receipt.begin_admission(unit(1, true)).unwrap(),
        ExchangeAdmissionStart::Observed(ExchangeAdmissionVerdict::Idempotent)
    );
    assert_eq!(receipt.observed_end(), None);
    assert_eq!(receipt.facts().custody_through, 1);
}

#[test]
fn empty_end_needs_no_grant_but_still_needs_real_input_completion() {
    let mut receipt = ExchangeStreamReceiverState::try_new(1).unwrap();
    assert_eq!(
        receipt.begin_admission(ExchangeUnitItem::End(sequence(2))),
        Err(ExchangeReceiptError::EndConflict)
    );
    receipt
        .begin_admission(ExchangeUnitItem::End(sequence(1)))
        .unwrap();
    assert_eq!(receipt.facts().custody_through, 1);
    assert_eq!(receipt.occupied_positions(), 0);
    assert_eq!(receipt.handed_off_through(), 0);
    assert_eq!(
        receipt.close_receiver(ExchangeUnitCloseDisposition::Consumed {
            final_sequence: sequence(1)
        }),
        Err(ExchangeReceiptError::InputNotConsumed)
    );
    receipt.complete_input_consumption().unwrap();
    receipt
        .close_receiver(ExchangeUnitCloseDisposition::Consumed {
            final_sequence: sequence(1),
        })
        .unwrap();
}

#[test]
fn unit_evidence_and_end_type_are_checked_before_duplicate_classification() {
    let mut receipt = ExchangeStreamReceiverState::try_new(1).unwrap();
    grant(&mut receipt, 1);
    let token = begin_preparation(&mut receipt, 1, true);
    assert_eq!(
        receipt.begin_admission(unit(1, false)),
        Err(ExchangeReceiptError::UnitConflict)
    );
    receipt.commit_custody(token).unwrap();
    receipt.hand_off(sequence(1)).unwrap();
    assert_eq!(
        receipt.begin_admission(unit(2, false)),
        Err(ExchangeReceiptError::EndConflict)
    );
    assert_eq!(
        receipt.register_demand(demand(2), 64),
        Err(ExchangeReceiptError::EndConflict)
    );
}
