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
use crate::runtime::exchange::{
    EndpointClose, ExchangeEndpointFactory, ExchangeFlowSnapshot, endpoint::fixture,
};
use crate::runtime::execution_runtime::ExchangeFlowLimits;
use crate::runtime::query_memory::QueryMemoryBinding;
use crate::runtime::task::io::exchange_unit::ExchangeDemandEntry;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::exchange_stream::ExchangeAdmissionVerdict;
use novarocks_execution_types::{
    AttemptId, FragmentNodeId, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

struct Fixture {
    factory: Arc<ExchangeEndpointFactory>,
    owner: Arc<ExchangeReceiveEndpoint>,
    a: ExchangeStreamIdentity,
    b: ExchangeStreamIdentity,
}

impl Fixture {
    fn new(window: usize, order: ExchangeInputOrder) -> Self {
        Self::with_memory(window, order, None)
    }

    fn with_memory(
        window: usize,
        order: ExchangeInputOrder,
        memory: Option<(
            &novarocks_memory::LocalMemoryManager,
            &novarocks_memory::MemoryTrackingContext,
        )>,
    ) -> Self {
        let limits = ExchangeFlowLimits::try_new(
            window,
            Duration::from_secs(30),
            NonZeroUsize::new(1024 * 1024).unwrap(),
        )
        .unwrap();
        let query =
            QueryExecutionId::new(QueryId::new(101, 102), AttemptId::new(1).unwrap()).unwrap();
        Self::build(
            Arc::new(ExchangeEndpointFactory::new(limits, None)),
            query,
            novarocks_cluster_types::testkit::worker_process_id(),
            FragmentNodeId::new(7),
            order,
            memory,
        )
    }

    fn build(
        factory: Arc<ExchangeEndpointFactory>,
        query: QueryExecutionId,
        process: WorkerProcessId,
        node: FragmentNodeId,
        order: ExchangeInputOrder,
        memory: Option<(
            &novarocks_memory::LocalMemoryManager,
            &novarocks_memory::MemoryTrackingContext,
        )>,
    ) -> Self {
        let task = |id| {
            TaskIdentity::new(
                query,
                StageId::new(id).unwrap(),
                TaskId::new(id).unwrap(),
                process,
            )
        };
        let destination = task(3);
        let sources = [1, 2].map(|id| ExchangeSource::new(task(id), id - 1));
        let [a, b] = sources
            .map(|source| ExchangeStreamIdentity::try_new(source, destination, node).unwrap());
        let (mut input, _) = fixture::from_sources(destination, node.get(), sources.to_vec());
        input.order = order;
        input.memory = memory.map(|(manager, scope)| {
            QueryMemoryBinding::for_worker_context(query, manager, scope.clone()).unwrap()
        });
        let owner = factory.create(input).unwrap();
        Self {
            factory,
            owner,
            a,
            b,
        }
    }

    fn facts(&self, stream: ExchangeStreamIdentity) -> ExchangeStreamFacts {
        self.owner.state().window.facts(stream)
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
            .unwrap();
        self.facts(stream)
    }

    fn try_deliver(
        &self,
        stream: ExchangeStreamIdentity,
        seq: u64,
        offset: u64,
        len: u64,
    ) -> Result<bool, ExchangeRefusal> {
        self.owner.take_custody(
            stream,
            ExchangeUnitRange {
                sequence: sequence(seq),
                start_offset: offset,
                wire_bytes: len,
            },
            &vec![1; len as usize],
        )
    }

    fn deliver(
        &self,
        stream: ExchangeStreamIdentity,
        seq: u64,
        offset: u64,
        len: u64,
    ) -> ExchangeAdmissionVerdict {
        if self.try_deliver(stream, seq, offset, len).unwrap() {
            ExchangeAdmissionVerdict::Applied
        } else {
            ExchangeAdmissionVerdict::Idempotent
        }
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
            .unwrap();
        self.facts(stream)
    }

    fn snapshot(&self) -> ExchangeFlowSnapshot {
        self.factory.try_flow_snapshot().unwrap()
    }
}

fn receiver_pool(
    capacity: u64,
    limit: u64,
) -> (
    novarocks_memory::LocalMemoryManager,
    novarocks_memory::MemoryTrackingContext,
) {
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};

    let manager = LocalMemoryManager::for_worker(capacity, 0, limit).unwrap();
    let query = manager
        .open_query(ExternalRef::new(101, 102), None)
        .unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(3),
        )
        .unwrap();
    (manager, scope)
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
    assert_eq!(f.facts(f.a).credit_end_offset, 15);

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
fn queued_large_head_blocks_small_grants_until_claim() {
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
        assert_eq!(f.facts(f.a).credit_end_offset, 40);
        assert_eq!(f.snapshot().granted_not_received_bytes, 40);
        assert_eq!(f.facts(f.b).credit_end_offset, 6);
        f.deliver(f.a, 1, 0, 40);
        let large = f.owner.claim(1, Some(f.a.source())).unwrap().unwrap();
        assert_eq!(large.sequence, sequence(1));
        assert_eq!(f.snapshot().granted_not_received_bytes, 2);
        assert_eq!(f.facts(f.b).credit_end_offset, 8);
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
    assert_eq!(f.facts(f.a).custody_through, 0);
    f.deliver(f.a, 1, 0, 3);
    assert_eq!(f.facts(f.a).custody_through, 3);
    assert!(f.owner.settle_consumed().is_err());

    let first = f.owner.claim(1, None).unwrap().unwrap();
    let second = f.owner.claim(2, None).unwrap().unwrap();
    assert_eq!(
        (first.sequence, second.sequence),
        (sequence(1), sequence(2))
    );
    assert!(f.owner.publish_handoffs(1, &[(f.a, sequence(2))]).is_err());
    f.owner.publish_handoffs(2, &[(f.a, sequence(2))]).unwrap();
    assert!(f.owner.settle_consumed().is_err());
    f.owner.publish_handoffs(1, &[(f.a, sequence(1))]).unwrap();
    f.owner.settle_consumed().unwrap();
    assert_eq!(
        f.facts(f.a).receiver_closed,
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
fn two_units_use_the_same_receive_window_with_or_without_pool_pressure() {
    const UNIT: u64 = 40 * 1024;
    let (manager, scope) = receiver_pool(64 * 1024, 64 * 1024);
    let mut pressure = scope.growth();
    for bytes in [0, 64 * 1024] {
        pressure.set_bytes(bytes).unwrap();
        let f = Fixture::with_memory(
            96 * 1024,
            ExchangeInputOrder::Unordered,
            Some((&manager, &scope)),
        );
        assert_eq!(
            f.backlog(f.a, 1, 0, UNIT * 2, &[UNIT, UNIT])
                .credit_end_offset,
            UNIT * 2
        );
        assert_eq!(f.snapshot().granted_not_received_bytes, UNIT * 2);
        assert_eq!(f.snapshot().received_not_claimed_bytes, 0);
        assert_eq!(f.snapshot().credit_publications, 1);
        assert_eq!(f.snapshot().floor_grants, 1);
        assert_eq!(scope.accounted_bytes(), bytes as i64);
        f.owner.shut(EndpointClose::Normal);
        assert_eq!(f.snapshot().granted_not_received_bytes, 0);
    }
    drop(pressure);
    assert_eq!(scope.accounted_bytes(), 0);
}

// The kernel test target does not install the allocation hook globally.
// Make one actual tagged allocation under the original receiving Task.
fn tagged_allocation(scope: &novarocks_memory::MemoryTrackingContext, bytes: usize) -> impl Drop {
    use novarocks_memory::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, Layout, System};
    struct Block(AttributingAllocator<System>, *mut u8, Layout);
    impl Drop for Block {
        fn drop(&mut self) {
            // SAFETY: this is the final owner of the exact allocation.
            unsafe {
                self.0.dealloc(self.1, self.2);
            }
        }
    }
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(bytes, 64).unwrap();
    // SAFETY: the layout is nonempty, representable and aligned.
    let raw = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!raw.is_null());
    Block(allocator, raw, layout)
}

#[test]
fn failed_second_copy_releases_only_the_preparing_range_before_cleanup() {
    use novarocks_failure_types::{FailureProjection, memory_reason};
    const UNIT: u64 = 40 * 1024;
    let (manager, scope) = receiver_pool(1 << 20, 64 * 1024);
    let f = Fixture::with_memory(
        96 * 1024,
        ExchangeInputOrder::Unordered,
        Some((&manager, &scope)),
    );
    f.backlog(f.a, 1, 0, UNIT * 2, &[UNIT, UNIT]);
    let first = tagged_allocation(&scope, UNIT as usize);
    f.deliver(f.a, 1, 0, UNIT);
    assert_eq!(f.snapshot().granted_not_received_bytes, UNIT);
    assert_eq!(f.snapshot().received_not_claimed_bytes, UNIT);
    let second = tagged_allocation(&scope, UNIT as usize);
    let failed = f.try_deliver(f.a, 2, UNIT, UNIT).unwrap_err();
    drop(second);
    assert_eq!(
        failed.failure_fact().reason(),
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
    );
    assert_eq!(f.facts(f.a).custody_through, 1);
    assert_eq!(f.snapshot().granted_not_received_bytes, 0);
    assert_eq!(f.snapshot().received_not_claimed_bytes, UNIT);
    assert_eq!(f.snapshot().preparing, 0);
    f.owner.shut(EndpointClose::FailureStop);
    drop(first);
    assert_eq!(scope.accounted_bytes(), 0);
}

// The copy runs outside the endpoint lock, so a close can land in its middle.
// A copy that ends afterwards must give back its window bytes and nothing else.
#[test]
fn a_copy_that_ends_after_the_close_is_not_custody_and_returns_its_window() {
    for how in [EndpointClose::Normal, EndpointClose::FailureStop] {
        let f = Fixture::new(16, ExchangeInputOrder::Unordered);
        f.backlog(f.a, 1, 0, 8, &[3, 5]);
        f.deliver(f.a, 1, 0, 3);
        let range = ExchangeUnitRange {
            sequence: sequence(2),
            start_offset: 3,
            wire_bytes: 5,
        };
        let taken = f.owner.take_custody_with(f.a, range, 5, |intake| {
            f.owner.shut(how);
            assert_eq!(f.snapshot().preparing, 1);
            assert_eq!(f.snapshot().granted_not_received_bytes, 5);
            assert_eq!(f.snapshot().received_not_claimed_bytes, 0);
            AlignedExchangeUnit::copy_from(&[1; 5], &intake.recipe)
        });
        assert!(!taken.unwrap(), "{how:?}");
        assert_eq!(f.snapshot().preparing, 0);
        assert_eq!(f.snapshot().granted_not_received_bytes, 0);
        assert_eq!(f.snapshot().received_not_claimed_bytes, 0);
        let answer = f.owner.register(ExchangeDemandEntry::test_end(f.a, 3, 8));
        match how {
            EndpointClose::Normal => {
                let facts = answer.unwrap().facts;
                assert_eq!(facts.custody_through, 1);
                assert_eq!(
                    facts.receiver_closed,
                    Some(ExchangeUnitCloseDisposition::Withdrawn)
                );
            }
            EndpointClose::FailureStop => {
                assert!(matches!(answer, Err(ExchangeRefusal::FailureStopped)));
            }
        }
    }
}

#[test]
fn metadata_limit_is_not_a_shorter_grant_even_if_another_claim_frees_space() {
    use novarocks_failure_types::{FailureProjection, memory_reason};
    for claim in [false, true] {
        let (manager, scope) = receiver_pool(1 << 20, 1024);
        let f = Fixture::with_memory(
            96 * 1024,
            ExchangeInputOrder::Unordered,
            Some((&manager, &scope)),
        );
        f.backlog(f.a, 1, 0, 8, &[4, 4]);
        f.deliver(f.a, 1, 0, 4);
        f.deliver(f.a, 2, 4, 4);
        let demand = ExchangeBacklog {
            next_sequence: sequence(3),
            start_offset: 8,
            pending_wire_bytes: 8,
            head_wire_bytes: 4,
            following_wire_lengths: vec![4],
        };
        f.owner
            .state()
            .window
            .streams
            .get_mut(&f.a)
            .unwrap()
            .register(&demand, 1024)
            .unwrap();
        let mut attempts = 0;
        let failed = f
            .owner
            .refill_with(RefillCaller::Service, |intake, capacity| {
                attempts += 1;
                let block = tagged_allocation(&scope, 2048);
                let result = prepare_records(intake, capacity);
                drop(block);
                if claim {
                    let claimed = f.owner.claim(1, None).unwrap().unwrap();
                    f.owner
                        .publish_handoffs(1, &[(claimed.stream, claimed.sequence)])
                        .unwrap();
                }
                result
            });
        let Err(error) = failed else {
            panic!("the original hard limit must end the refill")
        };
        assert_eq!(
            error.failure_fact().reason(),
            memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
        );
        assert_eq!(attempts, 1);
        assert_eq!(f.facts(f.a).credit_end_offset, 8);
        assert_eq!(f.snapshot().credit_publications, 1);
        assert_eq!(f.snapshot().granted_not_received_bytes, 0);
        assert_eq!(
            f.snapshot().received_not_claimed_bytes,
            if claim { 4 } else { 8 }
        );
        assert!(f.owner.state().window.refused.is_some());
        assert_eq!(scope.accounted_bytes(), 0);
        f.owner.shut(EndpointClose::FailureStop);
    }
}

#[test]
fn record_allocation_refusal_allows_a_shorter_contiguous_prefix() {
    let f = Fixture::new(96, ExchangeInputOrder::Unordered);
    let advertised = ExchangeBacklog {
        next_sequence: sequence(1),
        start_offset: 0,
        pending_wire_bytes: 16,
        head_wire_bytes: 4,
        following_wire_lengths: vec![4, 4, 4],
    };
    f.owner
        .state()
        .window
        .streams
        .get_mut(&f.a)
        .unwrap()
        .register(&advertised, 1024)
        .unwrap();
    f.owner
        .refill_with(RefillCaller::Service, |intake, capacity| {
            if capacity > 2 {
                return Err(ExchangeSlotError::Receipt(
                    ExchangeReceiptError::RecordStorageAllocation { bytes: 1 },
                )
                .into());
            }
            prepare_records(intake, capacity)
        })
        .unwrap();
    assert_eq!(f.facts(f.a).credit_end_offset, 8);
    assert_eq!(f.snapshot().granted_not_received_bytes, 8);
    assert_eq!(f.snapshot().credit_publications, 1);
    f.owner.refill().unwrap();
    assert_eq!(f.facts(f.a).credit_end_offset, 16);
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
        assert_eq!(state.window.occupied_bytes(), 0);
        let flow = state.window.streams.get_mut(&f.a).unwrap();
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
        .refill_with(RefillCaller::DataClaim, |_, capacity| {
            attempts.push(capacity);
            f.owner.publish_handoffs(1, &[(f.a, sequence(1))]).unwrap();
            Err(
                ExchangeSlotError::Receipt(ExchangeReceiptError::RecordStorageAllocation {
                    bytes: 1,
                })
                .into(),
            )
        })
        .unwrap();
    drop(claimed);
    assert!(progress == RefillProgress::EndDataStep);
    assert_eq!(attempts, [2]);
    assert_eq!(f.facts(f.a).credit_end_offset, 3);
    assert!(matches!(
        f.owner.state().window.refill_continuation,
        Some(RefillContinuation::Retry(stream, saved)) if stream == f.a && saved == range
    ));

    let (unit, ended_step) = f.owner.claim_for_data_step(1, None, true).unwrap();
    assert!(unit.is_none() && !ended_step);
    assert_eq!(f.facts(f.a).credit_end_offset, 8);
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
        .window
        .streams
        .get_mut(&f.b)
        .unwrap()
        .register(&advertise, 1024 * 1024)
        .unwrap();

    let mut record_attempts = 0;
    f.owner
        .refill_with(RefillCaller::Service, |intake, capacity| {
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
            prepare_records(intake, capacity)
        })
        .unwrap();
    assert_eq!(record_attempts, 2);
    assert_eq!(f.facts(f.b).credit_end_offset, 5);
    assert_eq!(f.snapshot().floor_grants, 2);
}

#[test]
fn one_window_per_task_and_node_keeps_sibling_streams_and_queries_independent() {
    let d7 = Fixture::new(16, ExchangeInputOrder::Unordered);
    let task = d7.a.destination();
    let worker = task.worker_process_id();
    let attach = |query, node| {
        Fixture::build(
            Arc::clone(&d7.factory),
            query,
            worker,
            FragmentNodeId::new(node),
            ExchangeInputOrder::Unordered,
            None,
        )
    };
    let d8 = attach(task.query_execution_id(), 8);
    let other = attach(
        QueryExecutionId::new(QueryId::new(201, 202), AttemptId::new(1).unwrap()).unwrap(),
        7,
    );
    assert_eq!(d7.snapshot().live_instances, 3);
    assert_eq!(d7.backlog(d7.a, 1, 0, 16, &[16]).credit_end_offset, 16);
    assert_eq!(d7.backlog(d7.b, 1, 0, 8, &[8]).credit_end_offset, 0);
    assert_eq!(d8.backlog(d8.b, 1, 0, 8, &[8]).credit_end_offset, 8);
    assert_eq!(
        other.backlog(other.a, 1, 0, 16, &[16]).credit_end_offset,
        16
    );
    d8.owner.shut(EndpointClose::Normal);
    assert_eq!(d7.end(d7.a, 2, 16).custody_through, 0);
    d7.deliver(d7.a, 1, 0, 16);
    let first = d7.owner.claim(1, Some(d7.a.source())).unwrap().unwrap();
    assert_eq!(first.sequence, sequence(1));
    d7.owner
        .publish_handoffs(1, &[(d7.a, sequence(1))])
        .unwrap();
    assert!(d7.owner.settle_consumed().is_err());
    assert_eq!(d7.facts(d7.b).credit_end_offset, 8);
    assert_eq!(d7.facts(d7.b).observed_end_sequence, None);
    d7.deliver(d7.b, 1, 0, 8);
    d7.end(d7.b, 2, 8);
    let second = d7.owner.claim(2, Some(d7.b.source())).unwrap().unwrap();
    assert_eq!(second.sequence, sequence(1));
    d7.owner
        .publish_handoffs(2, &[(d7.b, sequence(1))])
        .unwrap();
    d7.owner.settle_consumed().unwrap();
    d7.owner.shut(EndpointClose::Normal);
    drop(d7);
    assert_eq!(other.facts(other.a).credit_end_offset, 16);
    assert_eq!(other.facts(other.a).receiver_closed, None);
    assert_eq!(other.snapshot().live_instances, 2);
}

#[test]
fn optional_merge_credit_skips_an_oversized_source_but_never_its_head() {
    const MIB: u64 = 1 << 20;
    let limits = ExchangeFlowLimits::try_new(
        4 << 20,
        Duration::from_secs(30),
        NonZeroUsize::new(2 << 20).unwrap(),
    )
    .unwrap();
    let f = Fixture::build(
        Arc::new(ExchangeEndpointFactory::new(limits, None)),
        QueryExecutionId::new(QueryId::new(101, 102), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
        FragmentNodeId::new(7),
        ExchangeInputOrder::MergeSorted,
        None,
    );
    f.backlog(f.a, 1, 0, 2 * MIB, &[2 * MIB]);
    f.backlog(f.b, 1, 0, MIB, &[MIB]);
    let a = f.backlog(f.a, 2, 2 * MIB, 2 * MIB + 1, &[2 * MIB, 1]);
    assert_eq!(a.credit_end_offset, 2 * MIB);
    let b = f.backlog(f.b, 2, MIB, MIB / 2, &[MIB / 2]);
    assert_eq!(b.credit_end_offset, MIB + MIB / 2);
    assert_eq!(f.facts(f.a).credit_end_offset, 2 * MIB);
    assert_eq!(f.snapshot().reserved_heads, 0);
    f.deliver(f.a, 1, 0, 2 * MIB);
    let _first = f.owner.claim(0, Some(f.a.source())).unwrap().unwrap();
    assert_eq!(f.facts(f.a).credit_end_offset, 4 * MIB + 1);
    assert_eq!(f.snapshot().floor_grants, 2);
}

#[test]
fn each_missing_merge_head_can_cross_the_window_once_until_published() {
    let sibling = Fixture::new(16, ExchangeInputOrder::Unordered);
    let (mut input, streams) = fixture::input(sibling.a.destination(), 8, 3);
    input.order = ExchangeInputOrder::MergeSorted;
    let f = Fixture {
        factory: Arc::clone(&sibling.factory),
        owner: sibling.factory.create(input).unwrap(),
        a: streams[0],
        b: streams[1],
    };
    let c = streams[2];
    let pin = f.owner.consumer().unwrap();
    f.backlog(f.a, 1, 0, 16, &[16]);
    assert_eq!(f.backlog(f.b, 1, 0, 80, &[40, 40]).credit_end_offset, 40);
    assert_eq!(f.backlog(c, 1, 0, 48, &[24, 24]).credit_end_offset, 24);
    assert_eq!(f.snapshot().granted_not_received_bytes, 80);
    assert_eq!(f.snapshot().floor_grants, 3);
    for (stream, length) in [(f.b, 40), (c, 24)] {
        f.deliver(stream, 1, 0, length);
        assert_eq!(pin.merge_head(stream.source()).unwrap(), MergeHead::Ready);
        assert_eq!(
            f.deliver(stream, 1, 0, length),
            ExchangeAdmissionVerdict::Idempotent
        );
        let first = f.owner.claim(0, Some(stream.source())).unwrap().unwrap();
        assert_eq!(first.sequence, sequence(1));
        assert_eq!(
            pin.merge_head(stream.source()).unwrap(),
            MergeHead::Pending {
                handoff_needed: true
            }
        );
        assert_eq!(
            f.backlog(stream, 1, 0, length * 2, &[length, length])
                .credit_end_offset,
            length
        );
        let unaccepted = pin.handoff(vec![(stream, first.sequence)]);
        drop(unaccepted);
        assert_eq!(f.facts(stream).credit_end_offset, length);
    }
    assert_eq!(f.snapshot().floor_grants, 3);
    assert_eq!(f.snapshot().granted_not_received_bytes, 16);
    // No more claims or new advertisements are required.
    pin.handoff(vec![(f.b, sequence(1)), (c, sequence(1))])
        .publish()
        .unwrap();
    assert_eq!(f.facts(f.b).credit_end_offset, 80);
    assert_eq!(f.facts(c).credit_end_offset, 48);
    assert_eq!(f.snapshot().floor_grants, 5);
    assert_eq!(f.snapshot().granted_not_received_bytes, 80);
    assert_eq!(
        pin.merge_head(f.b.source()).unwrap(),
        MergeHead::Pending {
            handoff_needed: false
        }
    );
}

#[test]
fn merge_head_observation_requires_the_exact_contiguous_prefix() {
    let f = Fixture::new(16, ExchangeInputOrder::MergeSorted);
    let receiver = f.owner.consumer().unwrap();
    f.end(f.a, 3, 8);
    f.end(f.b, 1, 0);
    assert_eq!(receiver.merge_head(f.b.source()).unwrap(), MergeHead::End);
    f.backlog(f.a, 1, 0, 8, &[3, 5]);
    f.deliver(f.a, 2, 3, 5);
    assert_eq!(
        receiver.merge_head(f.a.source()).unwrap(),
        MergeHead::Pending {
            handoff_needed: false
        }
    );
    assert!(f.owner.claim(0, Some(f.a.source())).unwrap().is_none());
    f.deliver(f.a, 1, 0, 3);
    assert_eq!(receiver.merge_head(f.a.source()).unwrap(), MergeHead::Ready);
    let first = f.owner.claim(0, Some(f.a.source())).unwrap().unwrap();
    assert!(f.owner.claim(1, Some(f.a.source())).unwrap().is_none());
    assert_eq!(receiver.merge_head(f.a.source()).unwrap(), MergeHead::Ready);
    let second = f.owner.claim(0, Some(f.a.source())).unwrap().unwrap();
    assert_eq!(receiver.merge_head(f.a.source()).unwrap(), MergeHead::End);
    assert!(
        receiver
            .final_handoff(vec![(f.a, second.sequence)])
            .publish()
            .is_err()
    );
    assert!(f.owner.is_open());
    assert_eq!(f.facts(f.a).receiver_closed, None);
    receiver
        .final_handoff(vec![(f.a, first.sequence), (f.a, second.sequence)])
        .publish()
        .unwrap();
    for (stream, end) in [(f.a, 3), (f.b, 1)] {
        assert_eq!(
            f.facts(stream).receiver_closed,
            Some(ExchangeUnitCloseDisposition::Consumed {
                final_sequence: sequence(end)
            })
        );
    }
}

fn prepare_optional_merge_growth(f: &Fixture) {
    f.backlog(f.a, 1, 0, 3, &[3]);
    f.deliver(f.a, 1, 0, 3);
    let _claimed = f.owner.claim(0, Some(f.a.source())).unwrap().unwrap();
    let mut state = f.owner.state();
    let flow = state.window.flow(f.a);
    flow.units.shrink_to_fit();
    assert_eq!(flow.units.capacity(), 1);
    flow.register(
        &ExchangeBacklog {
            next_sequence: sequence(2),
            start_offset: 3,
            pending_wire_bytes: 10,
            head_wire_bytes: 5,
            following_wire_lengths: vec![5],
        },
        1024,
    )
    .unwrap();
}

fn refuse_records() -> ExchangeFailure {
    ExchangeSlotError::Receipt(ExchangeReceiptError::RecordStorageAllocation { bytes: 1 }).into()
}

#[test]
fn optional_refusal_still_funds_a_concurrent_first_head_without_a_release() {
    for caller in [RefillCaller::Service, RefillCaller::DataClaim] {
        let f = Fixture::new(16, ExchangeInputOrder::MergeSorted);
        let receiver = f.owner.consumer().unwrap();
        prepare_optional_merge_growth(&f);
        let before = receiver.observable().generation();
        let mut attempts = Vec::new();
        let progress = f
            .owner
            .refill_with(caller, |intake, capacity| {
                attempts.push(capacity);
                if attempts.len() == 1 {
                    assert_eq!(f.backlog(f.b, 1, 0, 5, &[5]).credit_end_offset, 0);
                }
                if capacity == 1 {
                    return prepare_records(intake, capacity);
                }
                assert!(
                    attempts.len() <= 2,
                    "optional head retried without progress"
                );
                Err(refuse_records())
            })
            .unwrap();
        if caller == RefillCaller::DataClaim {
            assert!(progress == RefillProgress::EndDataStep);
            assert_eq!(attempts, [3, 2]);
            assert!(receiver.merge_refill_pending());
            assert!(receiver.observable().generation() > before);
            assert_eq!(f.facts(f.b).credit_end_offset, 0);
            assert!(!receiver.resume_merge_refill().unwrap());
        } else {
            assert!(progress == RefillProgress::Continue);
            assert_eq!(attempts, [3, 2, 1]);
        }
        assert_eq!(f.facts(f.b).credit_end_offset, 5);
        assert_eq!(f.facts(f.a).credit_end_offset, 3);
        assert!(!receiver.merge_refill_pending());
        assert!(!f.owner.state().window.granting);
    }
}

#[test]
fn an_unfunded_required_merge_head_keeps_its_record_failure() {
    use novarocks_failure_types::FailureProjection;
    for caller in [RefillCaller::Service, RefillCaller::DataClaim] {
        let f = Fixture::new(16, ExchangeInputOrder::MergeSorted);
        prepare_optional_merge_growth(&f);
        let mut attempts = Vec::new();
        let result = f.owner.refill_with(caller, |_, capacity| {
            attempts.push(capacity);
            if attempts.len() == 1 {
                f.backlog(f.b, 1, 0, 5, &[5]);
            }
            Err(refuse_records())
        });
        let failure = if caller == RefillCaller::DataClaim {
            assert!(matches!(result, Ok(RefillProgress::EndDataStep)));
            assert_eq!(attempts, [3, 2]);
            f.owner
                .refill_with(RefillCaller::DataContinuation, |_, capacity| {
                    attempts.push(capacity);
                    Err(refuse_records())
                })
                .err()
                .unwrap()
        } else {
            result.err().unwrap()
        };
        assert_eq!(attempts, [3, 2, 1]);
        assert_eq!(failure.failure_fact(), refuse_records().failure_fact());
        assert_eq!(f.facts(f.b).credit_end_offset, 0);
        assert!(f.owner.state().window.refused.is_some());
    }
}

#[test]
fn optional_merge_growth_never_hides_a_task_limit_or_reopens_a_closed_input() {
    use novarocks_failure_types::{FailureProjection, memory_reason};
    let (manager, scope) = receiver_pool(1 << 20, 1024);
    let f = Fixture::with_memory(
        16,
        ExchangeInputOrder::MergeSorted,
        Some((&manager, &scope)),
    );
    prepare_optional_merge_growth(&f);
    let failure = f
        .owner
        .refill_with(RefillCaller::DataClaim, |intake, capacity| {
            f.backlog(f.b, 1, 0, 5, &[5]);
            let _block = tagged_allocation(&scope, 2048);
            prepare_records(intake, capacity)
        })
        .err()
        .unwrap();
    assert_eq!(
        failure.failure_fact().reason(),
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
    );
    assert!(f.owner.state().window.refused.is_some());
    assert_eq!(f.facts(f.b).credit_end_offset, 0);
    assert_eq!(scope.accounted_bytes(), 0);

    let f = Fixture::new(16, ExchangeInputOrder::MergeSorted);
    let mut receiver = f.owner.consumer().unwrap();
    prepare_optional_merge_growth(&f);
    f.owner
        .refill_with(RefillCaller::Service, |intake, capacity| {
            receiver.end_merge_demand().unwrap();
            prepare_records(intake, capacity)
        })
        .unwrap();
    assert!(f.owner.is_normally_closed());
    assert_eq!(f.snapshot().granted_not_received_bytes, 0);
    assert_eq!(f.snapshot().credit_publications, 1);
    assert!(!receiver.release_retired());
    assert!(receiver.release_retired());
}

#[test]
fn merge_withdrawal_and_task_cleanup_return_a_late_copy_once() {
    let f = Fixture::new(16, ExchangeInputOrder::MergeSorted);
    let mut receiver = f.owner.consumer().unwrap();
    f.backlog(f.a, 1, 0, 8, &[3, 5]);
    f.deliver(f.a, 1, 0, 3);
    let range = ExchangeUnitRange {
        sequence: sequence(2),
        start_offset: 3,
        wire_bytes: 5,
    };
    let taken = f.owner.take_custody_with(f.a, range, 5, |intake| {
        receiver.final_handoff(vec![]).publish().unwrap();
        receiver.end_merge_demand().unwrap();
        assert!(!receiver.release_retired());
        assert!(!receiver.release_retired());
        assert!(receiver.release_retired());
        f.owner.shut(EndpointClose::Normal);
        f.owner.shut(EndpointClose::Normal);
        assert_eq!(f.snapshot().preparing, 1);
        assert_eq!(f.snapshot().granted_not_received_bytes, 5);
        assert_eq!(f.snapshot().received_not_claimed_bytes, 0);
        AlignedExchangeUnit::copy_from(&[1; 5], &intake.recipe)
    });
    assert!(!taken.unwrap());
    assert_eq!(f.snapshot().preparing, 0);
    assert_eq!(f.snapshot().granted_not_received_bytes, 0);
    let facts = f
        .owner
        .register(ExchangeDemandEntry::test_end(f.a, 3, 8))
        .unwrap()
        .facts;
    assert_eq!(facts.custody_through, 1);
    assert_eq!(
        facts.receiver_closed,
        Some(ExchangeUnitCloseDisposition::Withdrawn)
    );
}

#[test]
fn final_merge_handoff_propagates_the_original_eof_memory_check() {
    use novarocks_failure_types::{FailureProjection, memory_reason};
    let (manager, scope) = receiver_pool(1 << 20, 1024);
    let f = Fixture::with_memory(
        16,
        ExchangeInputOrder::MergeSorted,
        Some((&manager, &scope)),
    );
    let receiver = f.owner.consumer().unwrap();
    f.backlog(f.a, 1, 0, 3, &[3]);
    f.deliver(f.a, 1, 0, 3);
    f.end(f.a, 2, 3);
    f.end(f.b, 1, 0);
    let unit = f.owner.claim(0, Some(f.a.source())).unwrap().unwrap();
    let handoff = receiver.final_handoff(vec![(unit.stream, unit.sequence)]);
    let block = tagged_allocation(&scope, 2048);
    let failure = handoff.publish().unwrap_err();
    drop(block);
    assert_eq!(
        failure.failure_fact().reason(),
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
    );
    assert!(f.owner.is_open());
    assert!(receiver.end_merge_demand().is_err());
    assert_eq!(f.facts(f.a).receiver_closed, None);
    assert_eq!(f.facts(f.b).receiver_closed, None);
}

#[test]
fn interleaved_merge_handoffs_validate_every_prefix_before_retiring_any() {
    let f = Fixture::new(16, ExchangeInputOrder::MergeSorted);
    for stream in [f.a, f.b] {
        f.backlog(stream, 1, 0, 8, &[3, 5]);
        f.deliver(stream, 1, 0, 3);
        f.deliver(stream, 2, 3, 5);
        f.end(stream, 3, 8);
        for _ in 0..2 {
            f.owner.claim(0, Some(stream.source())).unwrap().unwrap();
        }
    }
    let a1 = (f.a, sequence(1));
    let a2 = (f.a, sequence(2));
    let b1 = (f.b, sequence(1));
    let b2 = (f.b, sequence(2));
    assert!(f.owner.publish_handoffs(0, &[a1, b1, a1]).is_err());
    assert!(f.owner.publish_handoffs(0, &[a1, b2]).is_err());
    assert!(f.owner.publish_handoffs(1, &[a1, b1]).is_err());
    f.owner.publish_handoffs(0, &[a1, b1, b2, a2]).unwrap();
    assert_eq!(f.owner.state().window.drained_streams(), 2);
}
