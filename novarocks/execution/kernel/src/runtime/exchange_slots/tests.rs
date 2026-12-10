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
use crate::exec::chunk::ChunkSchema;
use crate::runtime::exchange::online_unit::prepare_recipe;
use novarocks_execution_types::ExchangeSource;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use std::num::NonZeroUsize;
use std::time::Duration;

struct Fixture {
    registry: ExchangeSlotRegistry,
    owner: ExchangeSlotInstance,
    a: ExchangeStreamIdentity,
    b: ExchangeStreamIdentity,
}

impl Fixture {
    fn new(window: usize, order: ExchangeInputOrder) -> Self {
        Self::with_work(window, order, 0, None)
    }

    fn with_work(
        window: usize,
        order: ExchangeInputOrder,
        ordinal: i64,
        work: Option<(Arc<novarocks_memory::MemoryAuthority>, Account)>,
    ) -> Self {
        let limits = ExchangeFlowLimits::try_new(
            window,
            Duration::from_secs(30),
            NonZeroUsize::new(1024 * 1024).unwrap(),
        )
        .unwrap();
        let registry = ExchangeSlotRegistry::with_directory_observation(limits, None);
        let query =
            QueryExecutionId::new(QueryId::new(101, 102), AttemptId::new(1).unwrap()).unwrap();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let task = |id| {
            TaskIdentity::new(
                query,
                StageId::new(id).unwrap(),
                TaskId::new(id).unwrap(),
                process,
            )
        };
        let destination = task(3);
        let task_key = UniqueId::new(5, 6 + ordinal);
        let node = FragmentNodeId::new(7);
        let stream = |id: u32| {
            ExchangeStreamIdentity::try_new(
                ExchangeSource::new(task(id), UniqueId::new(9, i64::from(id)), id - 1),
                destination,
                task_key,
                node,
            )
            .unwrap()
        };
        let a = stream(1);
        let b = stream(2);
        let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
        let schema = Arc::new(
            ChunkSchema::try_new_typed(
                Vec::new(),
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
        );
        let recipe = prepare_recipe(&schema, &[], factory.as_ref()).unwrap();
        let binding = work.map(|(authority, account)| {
            QueryMemoryBinding::try_new(query, authority, account).unwrap()
        });
        let owner = registry
            .register(
                ExchangeSlotRegistration {
                    task: destination,
                    task_key,
                    node,
                    streams: vec![a, b],
                    grantable_unit_bytes: 1024 * 1024,
                    order,
                },
                binding,
                recipe,
                Arc::new(Observable::default()),
            )
            .unwrap();
        Self {
            registry,
            owner,
            a,
            b,
        }
    }

    fn backlog(
        &self,
        stream: ExchangeStreamIdentity,
        seq: u64,
        start: u64,
        pending: u64,
        lengths: &[u64],
    ) -> ExchangeStreamFacts {
        self.owner
            .register_backlog(
                stream,
                ExchangeBacklog {
                    next_sequence: sequence(seq),
                    start_offset: start,
                    pending_wire_bytes: pending,
                    head_wire_bytes: lengths[0],
                    following_wire_lengths: lengths[1..].to_vec(),
                },
            )
            .unwrap()
    }

    fn deliver(
        &self,
        stream: ExchangeStreamIdentity,
        seq: u64,
        offset: u64,
        len: u64,
    ) -> ExchangeAdmissionVerdict {
        self.owner
            .receive(
                stream,
                ExchangeUnitRange {
                    sequence: sequence(seq),
                    start_offset: offset,
                    wire_bytes: len,
                },
                &vec![1; len as usize],
                None,
            )
            .unwrap()
    }

    fn end(&self, stream: ExchangeStreamIdentity, seq: u64, bytes: u64) -> ExchangeStreamFacts {
        self.owner
            .observe_end(
                stream,
                ExchangeEnd {
                    sequence: sequence(seq),
                    end_offset: bytes,
                },
            )
            .unwrap()
    }

    fn snapshot(&self) -> ExchangeFlowSnapshot {
        self.registry.try_flow_snapshot().unwrap()
    }
}

fn sequence(value: u64) -> ExchangeUnitSequence {
    ExchangeUnitSequence::try_new(value).unwrap()
}

#[test]
fn byte_credit_is_bounded_by_exact_unit_edges_and_claimed_bytes_are_reusable() {
    let f = Fixture::new(16, ExchangeInputOrder::Unordered);
    assert_eq!(f.backlog(f.a, 1, 0, 15, &[3, 5]).credit_end_offset, 8);
    assert_eq!(f.backlog(f.b, 1, 0, 6, &[6]).credit_end_offset, 6);
    assert_eq!(f.backlog(f.a, 3, 8, 7, &[7]).credit_end_offset, 8);
    assert_eq!(f.snapshot().granted_not_received_bytes, 14);
    assert_eq!(f.snapshot().received_not_claimed_bytes, 0);
    assert_eq!(f.deliver(f.a, 1, 0, 3), ExchangeAdmissionVerdict::Applied);
    assert_eq!(f.deliver(f.a, 2, 3, 5), ExchangeAdmissionVerdict::Applied);
    assert_eq!(f.deliver(f.b, 1, 0, 6), ExchangeAdmissionVerdict::Applied);
    assert_eq!(
        f.deliver(f.a, 1, 0, 3),
        ExchangeAdmissionVerdict::Idempotent
    );
    assert_eq!(f.snapshot().received_not_claimed_bytes, 14);
    assert_eq!(f.snapshot().granted_not_received_bytes, 0);

    let a = f.owner.claim(1, Some(f.a.source())).unwrap().unwrap();
    let b = f.owner.claim(2, Some(f.b.source())).unwrap().unwrap();
    assert_eq!(a.payload.as_slice(), &[1; 3]);
    assert_eq!(b.payload.as_slice(), &[1; 6]);
    let snapshot = f.snapshot();
    assert_eq!(snapshot.received_not_claimed_bytes, 5);
    assert_eq!(snapshot.granted_not_received_bytes, 7);
    assert_eq!(f.owner.facts(f.a).unwrap().credit_end_offset, 15);

    let different = Fixture::new(16, ExchangeInputOrder::Unordered);
    assert_eq!(
        different
            .backlog(different.a, 1, 0, 15, &[3])
            .credit_end_offset,
        3
    );
    assert_eq!(
        different
            .backlog(different.b, 1, 0, 6, &[6])
            .credit_end_offset,
        6
    );
    assert_eq!(
        different
            .backlog(different.a, 2, 3, 12, &[8, 4])
            .credit_end_offset,
        3
    );
}

#[test]
fn queued_large_head_blocks_small_grants_until_claim_or_original_stop() {
    for order in [
        ExchangeInputOrder::Unordered,
        ExchangeInputOrder::OrderedPerStream,
    ] {
        let f = Fixture::new(16, order);
        assert_eq!(f.backlog(f.b, 1, 0, 6, &[6]).credit_end_offset, 6);
        assert_eq!(f.backlog(f.a, 1, 0, 40, &[40]).credit_end_offset, 0);
        assert_eq!(f.backlog(f.b, 2, 6, 2, &[2]).credit_end_offset, 6);
        assert_eq!(f.snapshot().reserved_heads, 1);
        f.deliver(f.b, 1, 0, 6);
        let held = f.owner.claim(1, Some(f.b.source())).unwrap().unwrap();
        assert_eq!(held.sequence, sequence(1));
        assert_eq!(f.owner.facts(f.a).unwrap().credit_end_offset, 40);
        assert_eq!(f.snapshot().granted_not_received_bytes, 40);
        assert_eq!(f.owner.facts(f.b).unwrap().credit_end_offset, 6);
        f.owner.stop_sender(f.a).unwrap();
        assert_eq!(f.snapshot().granted_not_received_bytes, 2);
        assert_eq!(f.owner.facts(f.b).unwrap().credit_end_offset, 8);
    }
}

#[test]
fn early_end_and_out_of_order_custody_never_authorize_early_completion() {
    let f = Fixture::new(16, ExchangeInputOrder::Unordered);
    assert_eq!(f.end(f.a, 3, 8).custody_through, 0);
    assert_eq!(f.end(f.b, 1, 0).custody_through, 1);
    assert_eq!(f.backlog(f.a, 1, 0, 8, &[3, 5]).credit_end_offset, 8);
    f.deliver(f.a, 2, 3, 5);
    assert!(f.owner.claim(1, None).unwrap().is_none());
    assert_eq!(f.owner.facts(f.a).unwrap().custody_through, 0);
    f.deliver(f.a, 1, 0, 3);
    assert_eq!(f.owner.facts(f.a).unwrap().custody_through, 3);
    assert!(f.owner.complete().is_err());

    let first = f.owner.claim(1, None).unwrap().unwrap();
    let second = f.owner.claim(2, None).unwrap().unwrap();
    assert_eq!(
        (first.sequence, second.sequence),
        (sequence(1), sequence(2))
    );
    assert!(f.owner.publish_handoffs(1, &[(f.a, sequence(2))]).is_err());
    f.owner.publish_handoffs(2, &[(f.a, sequence(2))]).unwrap();
    assert!(f.owner.complete().is_err());
    f.owner.publish_handoffs(1, &[(f.a, sequence(1))]).unwrap();
    f.owner.complete().unwrap();
    assert_eq!(
        f.owner.facts(f.a).unwrap().receiver_closed,
        Some(ExchangeUnitCloseDisposition::Consumed {
            final_sequence: sequence(3)
        })
    );
}

#[test]
fn ordered_input_has_one_claimant_and_requires_contiguous_publication() {
    let f = Fixture::new(16, ExchangeInputOrder::OrderedPerStream);
    f.backlog(f.a, 1, 0, 8, &[3, 5]);
    f.deliver(f.a, 1, 0, 3);
    f.deliver(f.a, 2, 3, 5);
    assert_eq!(
        f.owner.claim(1, None).unwrap().unwrap().sequence,
        sequence(1)
    );
    assert!(f.owner.claim(2, None).unwrap().is_none());
    assert_eq!(
        f.owner.claim(1, None).unwrap().unwrap().sequence,
        sequence(2)
    );
    assert!(f.owner.publish_handoffs(1, &[(f.a, sequence(2))]).is_err());
    f.owner
        .publish_handoffs(1, &[(f.a, sequence(1)), (f.a, sequence(2))])
        .unwrap();
}

#[test]
fn a_gap_in_piggybacked_lengths_cannot_mint_an_unproved_byte_offset() {
    let f = Fixture::new(16, ExchangeInputOrder::Unordered);
    assert_eq!(f.backlog(f.a, 3, 8, 7, &[7]).credit_end_offset, 0);
    assert_eq!(f.backlog(f.a, 1, 0, 15, &[3]).credit_end_offset, 3);
    assert_eq!(f.backlog(f.a, 2, 3, 12, &[5]).credit_end_offset, 15);
}

#[test]
fn required_and_optional_credit_use_the_same_original_work_balance() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    use novarocks_memory::ExternalRef;
    use std::num::NonZeroU64;

    let authority = crate::runtime::execution_runtime::test_memory_authority();
    let account = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(64 * 1024).unwrap())
        .unwrap();
    let first = Fixture::with_work(
        96 * 1024,
        ExchangeInputOrder::Unordered,
        1,
        Some((Arc::clone(&authority), account.clone())),
    );
    let other = Fixture::with_work(
        96 * 1024,
        ExchangeInputOrder::Unordered,
        2,
        Some((authority, account)),
    );
    const UNIT: u64 = 40 * 1024;
    assert_eq!(
        first
            .backlog(first.a, 1, 0, UNIT * 2, &[UNIT, UNIT])
            .credit_end_offset,
        UNIT
    );
    assert_eq!(first.snapshot().granted_not_received_bytes, UNIT);
    assert!(
        first.snapshot().work_refused > 0,
        "the optional suffix has no Work payment"
    );

    let error = other
        .owner
        .register_backlog(
            other.a,
            ExchangeBacklog {
                next_sequence: sequence(1),
                start_offset: 0,
                pending_wire_bytes: UNIT,
                head_wire_bytes: UNIT,
                following_wire_lengths: Vec::new(),
            },
        )
        .expect_err("the other input's necessary head competes in the same Work");
    assert_eq!(error.failure_fact().class(), FailureClass::Resource);
    assert_eq!(other.snapshot().granted_not_received_bytes, 0);
    assert_eq!(other.owner.facts(other.a).unwrap().credit_end_offset, 0);
}

#[test]
fn a_data_refill_publishes_the_funded_prefix_and_stops_at_the_first_refusal() {
    let f = Fixture::new(128, ExchangeInputOrder::OrderedPerStream);
    f.backlog(f.a, 1, 0, 3, &[3]);
    f.deliver(f.a, 1, 0, 3);
    let demand = ExchangeBacklog {
        next_sequence: sequence(1),
        start_offset: 0,
        pending_wire_bytes: 23,
        head_wire_bytes: 5,
        following_wire_lengths: vec![7, 11],
    };
    f.owner
        .state()
        .streams
        .get_mut(&f.b)
        .unwrap()
        .register(&demand, 1024 * 1024)
        .unwrap();
    let authority = crate::runtime::execution_runtime::test_memory_authority();
    let pending = authority.maintain(0);
    let mut attempts = Vec::new();
    let progress = f
        .owner
        .refill_with(
            RefillCaller::DataClaim,
            |range| {
                attempts.push(range.sequence);
                if range.sequence == sequence(1) {
                    Ok(None)
                } else {
                    Err(ExchangeFundingUnavailable::SettlementPending(
                        pending.clone(),
                    ))
                }
            },
            |capacity| f.owner.prepare_records(capacity),
        )
        .unwrap();
    assert!(progress == RefillProgress::EndDataStep);
    assert_eq!(attempts, [sequence(1), sequence(2)]);
    assert_eq!(f.owner.facts(f.b).unwrap().credit_end_offset, 5);
    assert_eq!(f.snapshot().credit_publications, 2);
    assert_eq!(f.snapshot().work_refused, 1);
}

#[test]
fn a_refused_required_grant_yields_when_its_sender_stops_during_funding() {
    let f = Fixture::new(128, ExchangeInputOrder::OrderedPerStream);
    let (stopped, live) = if f.a < f.b { (f.a, f.b) } else { (f.b, f.a) };
    let demand = ExchangeBacklog {
        next_sequence: sequence(1),
        start_offset: 0,
        pending_wire_bytes: 7,
        head_wire_bytes: 7,
        following_wire_lengths: Vec::new(),
    };
    for stream in [stopped, live] {
        f.owner
            .state()
            .streams
            .get_mut(&stream)
            .unwrap()
            .register(&demand, 1024 * 1024)
            .unwrap();
    }
    let authority = crate::runtime::execution_runtime::test_memory_authority();
    let pending = authority.maintain(0);
    let mut attempts = 0;
    let progress = f
        .owner
        .refill_with(
            RefillCaller::DataClaim,
            |_| {
                attempts += 1;
                if attempts == 1 {
                    f.owner.stop_sender(stopped).unwrap();
                    Err(ExchangeFundingUnavailable::SettlementPending(
                        pending.clone(),
                    ))
                } else {
                    Ok(None)
                }
            },
            |capacity| f.owner.prepare_records(capacity),
        )
        .unwrap();
    assert!(progress == RefillProgress::EndDataStep);
    assert_eq!(attempts, 1);
    assert_eq!(f.owner.facts(stopped).unwrap().credit_end_offset, 0);
    assert_eq!(f.owner.facts(live).unwrap().credit_end_offset, 0);
    assert!(f.owner.state().waiting_for_work.is_none());
    assert!(matches!(
        f.owner.state().refill_continuation,
        Some(RefillContinuation::Recheck)
    ));

    let (unit, ended_step) = f.owner.claim_for_data_step(1, None, false).unwrap();
    assert!(unit.is_none() && !ended_step);
    assert_eq!(f.owner.facts(live).unwrap().credit_end_offset, 0);
    let (unit, ended_step) = f.owner.claim_for_data_step(1, None, true).unwrap();
    assert!(unit.is_none() && !ended_step);
    assert_eq!(f.owner.facts(live).unwrap().credit_end_offset, 7);
    assert!(f.owner.state().refill_continuation.is_none());
    assert_eq!(f.snapshot().floor_grants, 1);
    assert_eq!(f.snapshot().credit_publications, 1);
}

#[test]
fn a_required_grant_waits_for_supervised_coverage_and_publishes_only_once() {
    use novarocks_memory::ExternalRef;
    use std::num::NonZeroU64;

    let authority = crate::runtime::execution_runtime::test_memory_authority();
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(64 * 1024).unwrap())
        .unwrap();
    let f = Fixture::with_work(
        96 * 1024,
        ExchangeInputOrder::Unordered,
        1,
        Some((authority.clone(), work)),
    );
    let demand = ExchangeBacklog {
        next_sequence: sequence(1),
        start_offset: 0,
        pending_wire_bytes: 7,
        head_wire_bytes: 7,
        following_wire_lengths: Vec::new(),
    };
    f.owner
        .state()
        .streams
        .get_mut(&f.a)
        .unwrap()
        .register(&demand, 1024 * 1024)
        .unwrap();
    let pending = authority.maintain(0);
    let mut attempts = 0;
    let progress = f
        .owner
        .refill_with(
            RefillCaller::DataClaim,
            |_| {
                attempts += 1;
                Err(ExchangeFundingUnavailable::SettlementPending(
                    pending.clone(),
                ))
            },
            |_| panic!("record storage follows funded credit"),
        )
        .unwrap();
    assert!(progress == RefillProgress::EndDataStep);
    assert_eq!(attempts, 1);
    assert!(matches!(f.owner.state().waiting_for_work, Some((stream, _)) if stream == f.a));
    for first_poll in [true, false] {
        let (unit, _) = f.owner.claim_for_data_step(1, None, first_poll).unwrap();
        assert!(unit.is_none());
    }
    f.registry.poll_waiting_refunds(&pending);
    assert_eq!(f.owner.facts(f.a).unwrap().credit_end_offset, 0);
    assert_eq!(f.snapshot().work_refused, 1);

    let covered = authority.maintain(authority.settlement_page(1).unwrap());
    f.registry.poll_waiting_refunds(&covered);
    f.registry.poll_waiting_refunds(&covered);
    assert!(f.owner.state().waiting_for_work.is_none());
    assert_eq!(f.owner.facts(f.a).unwrap().credit_end_offset, 7);
    assert_eq!(f.snapshot().credit_publications, 1);
    assert_eq!(f.snapshot().floor_grants, 1);
    assert_eq!(f.snapshot().work_refused, 1);
}

#[test]
fn the_last_claim_retries_a_concurrent_optional_funding_refusal() {
    use novarocks_memory::ExternalRef;
    use std::num::NonZeroU64;

    let authority = crate::runtime::execution_runtime::test_memory_authority();
    let account = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(64 * 1024).unwrap())
        .unwrap();
    let f = Fixture::with_work(
        96 * 1024,
        ExchangeInputOrder::Unordered,
        1,
        Some((Arc::clone(&authority), account.clone())),
    );
    let held = Fixture::with_work(
        96 * 1024,
        ExchangeInputOrder::Unordered,
        2,
        Some((authority, account)),
    );
    const UNIT: u64 = 40 * 1024;
    assert_eq!(
        held.backlog(held.a, 1, 0, UNIT, &[UNIT]).credit_end_offset,
        UNIT
    );
    assert_eq!(f.backlog(f.a, 1, 0, 3, &[3]).credit_end_offset, 3);
    f.deliver(f.a, 1, 0, 3);
    assert_eq!(f.snapshot().received_not_claimed_bytes, 3);
    let advertise = ExchangeBacklog {
        next_sequence: sequence(1),
        start_offset: 0,
        pending_wire_bytes: UNIT,
        head_wire_bytes: UNIT,
        following_wire_lengths: Vec::new(),
    };
    f.owner
        .state()
        .streams
        .get_mut(&f.b)
        .unwrap()
        .register(&advertise, 1024 * 1024)
        .unwrap();

    let mut funding_attempts = 0;
    f.owner
        .refill_with(
            RefillCaller::Service,
            |range| {
                let result = f.owner.funding(range);
                funding_attempts += 1;
                if funding_attempts == 1 {
                    assert!(
                        matches!(result, Err(ExchangeFundingUnavailable::Refused(_))),
                        "{result:?}"
                    );
                    let claimed = f.owner.claim(1, None).unwrap().unwrap();
                    assert_eq!(claimed.stream, f.a);
                    f.owner.publish_handoffs(1, &[(f.a, sequence(1))]).unwrap();
                    drop(claimed);
                    held.owner.stop_sender(held.a).unwrap();
                }
                result
            },
            |capacity| f.owner.prepare_records(capacity),
        )
        .unwrap();
    assert_eq!(funding_attempts, 2);
    assert_eq!(f.owner.facts(f.b).unwrap().credit_end_offset, UNIT);
    assert_eq!(f.snapshot().floor_grants, 2);
}

#[test]
fn the_last_claim_defers_the_original_optional_range_to_the_next_data_step() {
    use novarocks_memory::ExternalRef;
    use std::num::NonZeroU64;

    let authority = crate::runtime::execution_runtime::test_memory_authority();
    let account = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(64 * 1024).unwrap())
        .unwrap();
    let f = Fixture::with_work(
        96 * 1024,
        ExchangeInputOrder::OrderedPerStream,
        1,
        Some((Arc::clone(&authority), account.clone())),
    );
    let held = Fixture::with_work(
        96 * 1024,
        ExchangeInputOrder::OrderedPerStream,
        2,
        Some((authority, account)),
    );
    const UNIT: u64 = 40 * 1024;
    assert_eq!(
        held.backlog(held.a, 1, 0, UNIT, &[UNIT]).credit_end_offset,
        UNIT
    );
    assert_eq!(f.backlog(f.a, 1, 0, 3, &[3]).credit_end_offset, 3);
    f.deliver(f.a, 1, 0, 3);
    f.end(f.a, 2, 3);
    let demand = ExchangeBacklog {
        next_sequence: sequence(1),
        start_offset: 0,
        pending_wire_bytes: UNIT,
        head_wire_bytes: UNIT,
        following_wire_lengths: Vec::new(),
    };
    let range = ExchangeUnitRange {
        sequence: sequence(1),
        start_offset: 0,
        wire_bytes: UNIT,
    };
    f.owner
        .state()
        .streams
        .get_mut(&f.b)
        .unwrap()
        .register(&demand, 1024 * 1024)
        .unwrap();
    let mut attempts = Vec::new();
    let mut after_release = None;
    let first_step = f
        .owner
        .refill_with(
            RefillCaller::DataClaim,
            |candidate| {
                attempts.push(candidate);
                let result = f.owner.funding(candidate);
                assert!(
                    matches!(result, Err(ExchangeFundingUnavailable::Refused(_))),
                    "{result:?}"
                );
                let (claimed, ended_step) = f.owner.claim_for_data_step(1, None, true).unwrap();
                let claimed = claimed.expect("the racing consumer claims the last ready Unit");
                assert!(!ended_step);
                assert_eq!(claimed.stream, f.a);
                assert_eq!(claimed.sequence, sequence(1));
                f.owner.publish_handoffs(1, &[(f.a, sequence(1))]).unwrap();
                drop(claimed);
                held.owner.stop_sender(held.a).unwrap();
                after_release = Some(f.owner.instance.observable.generation());
                result
            },
            |capacity| f.owner.prepare_records(capacity),
        )
        .unwrap();
    assert!(first_step == RefillProgress::EndDataStep);
    assert_eq!(attempts, vec![range]);
    assert_eq!(f.owner.facts(f.b).unwrap().credit_end_offset, 0);
    assert_eq!(f.owner.status(1), (0, 1, false, false));
    assert!(matches!(
        f.owner.state().refill_continuation,
        Some(RefillContinuation::Retry(stream, saved)) if stream == f.b && saved == range
    ));
    assert_ne!(
        Some(f.owner.instance.observable.generation()),
        after_release,
        "the receiver publishes its retained grant continuation"
    );

    let (claimed, ended_step) = f.owner.claim_for_data_step(1, None, false).unwrap();
    assert!(claimed.is_none());
    assert!(!ended_step);
    assert_eq!(f.owner.facts(f.b).unwrap().credit_end_offset, 0);

    let (claimed, ended_step) = f.owner.claim_for_data_step(1, None, true).unwrap();
    assert!(!ended_step);
    assert!(
        claimed.is_none(),
        "the next step retries even with an empty ready queue"
    );
    assert!(f.owner.state().refill_continuation.is_none());
    assert_eq!(f.owner.facts(f.b).unwrap().credit_end_offset, UNIT);
    assert_eq!(f.snapshot().floor_grants, 2);
    assert_eq!(f.snapshot().credit_publications, 2);
    f.deliver(f.b, 1, 0, UNIT);
    f.end(f.b, 2, UNIT);
    let (claimed, ended_step) = f.owner.claim_for_data_step(1, None, true).unwrap();
    let claimed = claimed.expect("the exact previously refused range is delivered");
    assert!(!ended_step);
    assert_eq!((claimed.stream, claimed.sequence), (f.b, range.sequence));
    assert!(
        f.owner.complete().is_err(),
        "the claim alone cannot complete the End prefix"
    );
    f.owner
        .publish_handoffs(1, &[(f.b, range.sequence)])
        .unwrap();
    drop(claimed);
    f.owner.complete().unwrap();
    assert_eq!(f.owner.status(1), (0, 2, false, false));
}

#[test]
fn a_required_grant_defers_record_allocation_retry_after_a_handoff() {
    let f = Fixture::new(16, ExchangeInputOrder::OrderedPerStream);
    f.backlog(f.a, 1, 0, 3, &[3]);
    f.deliver(f.a, 1, 0, 3);
    let claimed = f.owner.claim(1, None).unwrap().unwrap();
    assert_eq!((claimed.stream, claimed.sequence), (f.a, sequence(1)));
    let demand = ExchangeBacklog {
        next_sequence: sequence(2),
        start_offset: 3,
        pending_wire_bytes: 5,
        head_wire_bytes: 5,
        following_wire_lengths: Vec::new(),
    };
    {
        let mut state = f.owner.state();
        assert_eq!(state.occupied_bytes(), 0);
        let flow = state.streams.get_mut(&f.a).unwrap();
        flow.units.shrink_to_fit();
        assert_eq!(flow.units.capacity(), 1);
        flow.register(&demand, 1024 * 1024).unwrap();
    }
    let range = ExchangeUnitRange {
        sequence: sequence(2),
        start_offset: 3,
        wire_bytes: 5,
    };
    let mut attempts = Vec::new();
    let progress = f
        .owner
        .refill_with(
            RefillCaller::DataClaim,
            |candidate| {
                attempts.push(candidate);
                Ok(None)
            },
            |_| {
                f.owner.publish_handoffs(1, &[(f.a, sequence(1))]).unwrap();
                Err(
                    ExchangeSlotError::Receipt(ExchangeReceiptError::RecordStorageAllocation {
                        bytes: 1,
                    })
                    .into(),
                )
            },
        )
        .unwrap();
    drop(claimed);
    assert!(progress == RefillProgress::EndDataStep);
    assert_eq!(attempts, [range]);
    assert_eq!(f.owner.facts(f.a).unwrap().credit_end_offset, 3);
    assert!(matches!(
        f.owner.state().refill_continuation,
        Some(RefillContinuation::Retry(stream, saved)) if stream == f.a && saved == range
    ));

    let (unit, ended_step) = f.owner.claim_for_data_step(1, None, true).unwrap();
    assert!(unit.is_none() && !ended_step);
    assert_eq!(f.owner.facts(f.a).unwrap().credit_end_offset, 8);
    assert_eq!(f.snapshot().floor_grants, 2);
}

#[test]
fn the_last_claim_retries_a_concurrent_optional_record_storage_refusal() {
    let f = Fixture::new(16, ExchangeInputOrder::OrderedPerStream);
    assert_eq!(f.backlog(f.a, 1, 0, 3, &[3]).credit_end_offset, 3);
    f.deliver(f.a, 1, 0, 3);
    let advertise = ExchangeBacklog {
        next_sequence: sequence(1),
        start_offset: 0,
        pending_wire_bytes: 5,
        head_wire_bytes: 5,
        following_wire_lengths: Vec::new(),
    };
    f.owner
        .state()
        .streams
        .get_mut(&f.b)
        .unwrap()
        .register(&advertise, 1024 * 1024)
        .unwrap();

    let mut record_attempts = 0;
    f.owner
        .refill_with(
            RefillCaller::Service,
            |range| f.owner.funding(range),
            |capacity| {
                record_attempts += 1;
                if record_attempts == 1 {
                    let claimed = f.owner.claim(1, None).unwrap().unwrap();
                    assert_eq!(claimed.stream, f.a);
                    f.owner.publish_handoffs(1, &[(f.a, sequence(1))]).unwrap();
                    return Err(ExchangeSlotError::Receipt(
                        ExchangeReceiptError::RecordStorageAllocation { bytes: 1 },
                    )
                    .into());
                }
                f.owner.prepare_records(capacity)
            },
        )
        .unwrap();
    assert_eq!(record_attempts, 2);
    assert_eq!(f.owner.facts(f.b).unwrap().credit_end_offset, 5);
    assert_eq!(f.snapshot().floor_grants, 2);
}
