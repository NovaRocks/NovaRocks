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
use crate::{
    exec::{
        chunk::typed_fixture,
        pipeline::driver_step::{DriverTurn, check_work},
    },
    runtime::runtime_state::RuntimeErrorState,
};
use arrow::{
    array::{ArrayRef, Int64Array},
    buffer::{Buffer, ScalarBuffer},
    datatypes::DataType,
};
use novarocks_failure_types::{FailureClass, FailureProjection, ResourceDimension, ResourceScope};
use novarocks_memory::{
    AuthorityConfig, CapacityError, ExternalRef, MemoryAuthority,
    attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator},
};
use novarocks_type_contract::FunctionValueType;
use novarocks_types::SlotId;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    num::NonZeroU64,
    ptr::NonNull,
    sync::atomic::AtomicPtr,
};

const ROWS: usize = 3;
const NARROW_BYTES: usize = 1024;
const WIDE_BYTES: usize = 16 * 1024;
const NARROW_CHARGE: u64 = (NARROW_BYTES + ATTRIBUTION_TOKEN_BYTES) as u64;
const WIDE_CHARGE: u64 = (WIDE_BYTES + ATTRIBUTION_TOKEN_BYTES) as u64;

fn work(limit: u64) -> (MemoryAuthority, Account) {
    let mut config = AuthorityConfig::new(128 * 1024, 64 * 1024, 64 * 1024);
    config.max_accounts = 32;
    config.metadata_budget_bytes = 16 * 1024;
    config.max_active_owners = 4;
    let authority = MemoryAuthority::new(config).unwrap();
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(limit).unwrap())
        .unwrap();
    (authority, work)
}

fn fixture_chunk(columns: Vec<ArrayRef>) -> Chunk {
    let geometry = columns.len();
    typed_fixture::columns(
        &["narrow", "wide"][..geometry],
        &[SlotId(0), SlotId(1)][..geometry],
        &vec![FunctionValueType::new(DataType::Int64, false); geometry],
        columns,
        ROWS,
    )
}

fn fixture() -> Chunk {
    fixture_chunk(vec![Arc::new(Int64Array::from(vec![3, 7, 3]))])
}

fn append(lane: &RetainedLane, input: &Chunk, ordinals: &[usize], work: &Account) -> bool {
    let control = RuntimeErrorState::default();
    let mut turn = DriverTurn::new(NonZeroU64::MIN);
    let mut conversions = Default::default();
    let mut step =
        DriverStep::new(&control, &mut turn, &mut conversions).with_delivery_account(Some(work));
    let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
    lane.append(input, ordinals, Some(factory.as_ref()), &mut step)
        .unwrap()
}

const TEST_CLEANUP_ROWS: std::num::NonZeroUsize = std::num::NonZeroUsize::new(16).unwrap();

fn borrow(lane: &RetainedLane, reader: usize) -> (RetainedPosition, Chunk) {
    let RetainedRead::Batch { position, chunk } = lane.read(reader).unwrap() else {
        panic!("expected a retained batch")
    };
    (position, chunk)
}

#[test]
fn independent_lane_cursors_need_acknowledgement_and_preserve_zero_column_rows() {
    let (_authority, work) = work(16 * 1024);
    let lane = RetainedLane::new(2, TEST_CLEANUP_ROWS).unwrap();
    let empty_lane = RetainedLane::new(2, TEST_CLEANUP_ROWS).unwrap();
    let input = fixture();
    let RetainedRead::Pending { generation } = lane.read(0).unwrap() else {
        panic!("new producer lane must have no batch")
    };
    let demand = lane.demand_events().generation();

    assert!(append(&lane, &input, &[], &work));
    assert_ne!(lane.events().generation(), generation);
    lane.seal();
    empty_lane.seal();
    for reader in 0..2 {
        assert!(matches!(
            empty_lane.read(reader).unwrap(),
            RetainedRead::End
        ));
        empty_lane.withdraw(reader).unwrap();
    }
    assert_eq!(empty_lane.cleanup_turn().progress, CleanupProgress::Idle);
    assert_eq!(empty_lane.snapshot(None).unwrap().cursor_capacity, 0);

    let (first, batch) = borrow(&lane, 0);
    let (peek, alias) = borrow(&lane, 0);
    assert_eq!(first, peek);
    assert!(std::ptr::eq(batch.record_batch(), alias.record_batch()));
    assert_eq!(batch.len(), ROWS);
    assert!(batch.columns().is_empty());
    assert_eq!(lane.snapshot(Some(0)).unwrap().reader_lag, Some(1));
    assert_eq!(lane.cleanup_turn().removed_batches, 0);

    lane.acknowledge(0, first).unwrap();
    assert!(matches!(lane.read(0).unwrap(), RetainedRead::End));
    lane.withdraw(0).unwrap();
    assert_eq!(lane.demand_events().generation(), demand);
    assert!(lane.has_demand());
    assert_eq!(lane.cleanup_turn().removed_batches, 0);

    let (other, alias) = borrow(&lane, 1);
    assert_eq!(other, first);
    assert_eq!(alias.len(), ROWS);
    lane.acknowledge(1, other).unwrap();
    assert!(matches!(lane.read(1).unwrap(), RetainedRead::End));
    assert_eq!(lane.cleanup_turn().removed_batches, 1);
    assert_eq!(lane.snapshot(None).unwrap().directory_capacity, 0);
    lane.withdraw(1).unwrap();
    assert_ne!(lane.demand_events().generation(), demand);
    assert_eq!(lane.cleanup_turn().progress, CleanupProgress::Idle);
    assert!(!lane.has_demand());
    assert!(!append(&lane, &input, &[0], &work));
}

#[test]
fn one_item_cleanup_pages_separate_zero_byte_batches_directory_and_cursors() {
    let (_authority, work) = work(16 * 1024);
    let lane = RetainedLane::new(1, std::num::NonZeroUsize::MIN).unwrap();
    let input = fixture();
    for _ in 0..SEGMENT_BATCHES {
        assert!(append(&lane, &input, &[], &work));
    }
    let (_, chunk) = borrow(&lane, 0);
    assert!(chunk.columns().is_empty());
    assert_eq!(chunk.logical_bytes(), 0);
    drop(chunk);
    lane.withdraw(0).unwrap();

    let wake = lane.cleanup_events().generation();
    for queued in (0..SEGMENT_BATCHES).rev() {
        let cleanup = lane.cleanup_turn();
        assert_eq!(cleanup.removed_batches, 1);
        assert_eq!(cleanup.queued_batches, queued);
        assert!(!cleanup.released_metadata);
        assert_eq!(cleanup.progress, CleanupProgress::Runnable);
    }
    let before_directory = lane.snapshot(None).unwrap();
    assert_eq!(before_directory.segment_slots, 0);
    assert!(before_directory.directory_capacity > 0);
    assert!(before_directory.cursor_capacity > 0);

    let directory = lane.cleanup_turn();
    assert_eq!(directory.removed_batches, 0);
    assert!(directory.released_metadata);
    assert_eq!(directory.directory_capacity, 0);
    assert!(directory.cursor_capacity > 0);
    assert_eq!(directory.progress, CleanupProgress::Runnable);

    let cursors = lane.cleanup_turn();
    assert_eq!(cursors.removed_batches, 0);
    assert!(cursors.released_metadata);
    assert_eq!(cursors.cursor_capacity, 0);
    assert_eq!(cursors.progress, CleanupProgress::Idle);
    assert_ne!(lane.cleanup_events().generation(), wake);
}

#[test]
fn withdrawing_a_slow_reader_reclaims_in_bounded_turns_with_live_sibling() {
    let (_authority, work) = work(16 * 1024);
    let lane = RetainedLane::new(5, TEST_CLEANUP_ROWS).unwrap();
    let input = fixture();
    for unused in 2..5 {
        lane.withdraw(unused).unwrap();
    }
    let batches = SEGMENT_BATCHES * (INITIAL_DIRECTORY_CAPACITY + 1) + 3;
    for _ in 0..batches {
        assert!(append(&lane, &input, &[0], &work));
        let (pos, chunk) = borrow(&lane, 0);
        assert!(std::ptr::eq(chunk.record_batch(), input.record_batch()));
        lane.acknowledge(0, pos).unwrap();
    }
    let snapshot = lane.snapshot(Some(1)).unwrap();
    assert_eq!(snapshot.reader_lag, Some(batches));
    assert_eq!(snapshot.queued_rows, (batches * ROWS) as u128);
    assert!(snapshot.directory_capacity > INITIAL_DIRECTORY_CAPACITY);
    assert_eq!(lane.cleanup_turn().progress, CleanupProgress::Idle);

    lane.withdraw(1).unwrap();
    let mut turn = lane.cleanup_turn();
    assert_eq!(turn.progress, CleanupProgress::Runnable);
    assert_eq!(turn.removed_batches, TEST_CLEANUP_ROWS.get());
    assert_eq!(turn.queued_batches, batches - TEST_CLEANUP_ROWS.get());
    let mut removed = turn.removed_batches;
    while turn.progress == CleanupProgress::Runnable {
        assert!(lane.has_demand());
        turn = lane.cleanup_turn();
        assert!(turn.removed_batches <= TEST_CLEANUP_ROWS.get());
        removed += turn.removed_batches;
    }
    assert_eq!(turn.progress, CleanupProgress::Idle);
    assert_eq!(removed, batches);
    let snapshot = lane.snapshot(Some(0)).unwrap();
    assert_eq!(snapshot.queued_batches, 0);
    assert_eq!(snapshot.segment_slots, 0);
    assert_eq!(snapshot.directory_capacity, 0);
    assert!(snapshot.cursor_capacity > 0);
    assert_eq!(snapshot.reader_lag, Some(0));

    assert!(append(&lane, &input, &[0], &work));
    let (pos, _) = borrow(&lane, 0);
    assert_eq!(pos.0, batches);
    lane.withdraw(0).unwrap();
    let turn = lane.cleanup_turn();
    assert_eq!(turn.removed_batches, 1);
    assert_eq!(turn.progress, CleanupProgress::Idle);
    assert_eq!(lane.snapshot(None).unwrap().cursor_capacity, 0);
}

struct Backing {
    allocator: Arc<AttributingAllocator<System>>,
    pointer: AtomicPtr<u8>,
    layout: Layout,
}

impl Drop for Backing {
    fn drop(&mut self) {
        // SAFETY: this owner holds the original allocation and layout until
        // the last Arrow buffer alias has been released.
        unsafe { self.allocator.dealloc(*self.pointer.get_mut(), self.layout) }
    }
}

fn buffer(allocator: &Arc<AttributingAllocator<System>>, bytes: usize) -> Buffer {
    let layout = Layout::from_size_align(bytes, align_of::<i64>()).unwrap();
    // SAFETY: the layout is valid and storage is initialized. The immutable
    // allocation transfers to the Buffer and its final custom owner.
    let ptr = NonNull::new(unsafe { allocator.alloc_zeroed(layout) }).unwrap();
    let owner = Arc::new(Backing {
        allocator: allocator.clone(),
        pointer: AtomicPtr::new(ptr.as_ptr()),
        layout,
    });
    unsafe { Buffer::from_custom_allocation(ptr, bytes, owner) }
}

fn column(buffer: Buffer) -> ArrayRef {
    Arc::new(Int64Array::new(ScalarBuffer::new(buffer, 0, ROWS), None))
}

fn prepared_chunk(work: &Account, make_columns: impl FnOnce() -> Vec<ArrayRef>) -> Chunk {
    run_work(Some(work), || Ok(fixture_chunk(make_columns()))).unwrap()
}

#[test]
fn last_withdrawal_wins_a_prepared_append_without_a_publication() {
    let (_authority, work) = work(NARROW_CHARGE);
    let lane = RetainedLane::new(1, TEST_CLEANUP_ROWS).unwrap();
    let allocator = Arc::new(AttributingAllocator::new(System));
    let chunk = prepared_chunk(&work, || vec![column(buffer(&allocator, WIDE_BYTES))]);
    assert_eq!(allocator.snapshot().live_bytes, WIDE_CHARGE);
    lane.withdraw(0).unwrap();
    let generation = lane.events().generation();
    assert!(
        !lane
            .append_prepared(chunk, Some(&work), || check_work(Some(&work)))
            .unwrap()
    );
    assert_eq!(lane.events().generation(), generation);
    assert_eq!(lane.snapshot(None).unwrap().queued_batches, 0);
    assert_eq!(allocator.snapshot().live_bytes, 0);
    assert_eq!(work.work_committed_bytes(), Some(0));
    assert_eq!(work.work_terminal_failure(), None);
    assert_eq!(lane.cleanup_turn().progress, CleanupProgress::Idle);
}

#[test]
fn rejected_publication_keeps_the_old_prefix_and_cleanup_releases_actual_aliases() {
    let limit = NARROW_CHARGE;
    let (_authority, work) = work(limit);
    let lane = RetainedLane::new(2, TEST_CLEANUP_ROWS).unwrap();
    let allocator = Arc::new(AttributingAllocator::new(System));

    let old = prepared_chunk(&work, || vec![column(buffer(&allocator, NARROW_BYTES))]);
    assert!(
        lane.append_prepared(old.clone(), Some(&work), || check_work(Some(&work)))
            .unwrap()
    );
    for _ in 0..TEST_CLEANUP_ROWS.get() {
        assert!(append(&lane, &old, &[0], &work));
    }
    drop(old);
    let (first, held) = borrow(&lane, 0);
    lane.acknowledge(0, first).unwrap();
    let snapshot = lane.snapshot(Some(0)).unwrap();
    let generation = lane.events().generation();

    let unpublished = prepared_chunk(&work, || vec![column(buffer(&allocator, WIDE_BYTES))]);
    let cause = lane
        .append_prepared(unpublished, Some(&work), || check_work(Some(&work)))
        .unwrap_err();
    let fact = cause.failure_fact();
    assert_eq!(fact.class(), FailureClass::Resource);
    assert_eq!((fact.reason().domain(), fact.reason().code()), (3, 1));
    let resources = fact.resource().unwrap();
    assert_eq!(resources.constraint_scope, Some(ResourceScope::Query));
    assert_eq!(resources.dimension, ResourceDimension::Bytes);
    assert_eq!(resources.limit, Some(limit));
    assert_eq!(resources.requested, None);
    assert_eq!(resources.required_growth, None);
    assert_eq!(resources.live, None);
    assert!(resources.committed.unwrap() > limit);
    assert!(matches!(
        work.work_terminal_failure(),
        Some(CapacityError::QueryLimit(_))
    ));
    assert_eq!(snapshot, lane.snapshot(Some(0)).unwrap());
    assert_eq!(lane.events().generation(), generation);
    assert_eq!(borrow(&lane, 1).0, first);
    assert_eq!(allocator.snapshot().live_bytes, limit);

    lane.stop();
    assert!(matches!(lane.read(1).unwrap(), RetainedRead::Stopped));
    let first_cleanup = lane.cleanup_turn();
    assert_eq!(
        (
            first_cleanup.progress,
            first_cleanup.removed_batches,
            first_cleanup.queued_batches
        ),
        (CleanupProgress::Runnable, TEST_CLEANUP_ROWS.get(), 1),
    );
    assert_eq!(lane.cleanup_turn().progress, CleanupProgress::Idle);
    assert_eq!(lane.snapshot(None).unwrap().directory_capacity, 0);
    assert_eq!(lane.snapshot(None).unwrap().cursor_capacity, 0);
    assert_eq!(allocator.snapshot().live_bytes, limit);
    assert_eq!(work.work_committed_bytes(), Some(limit));
    drop(held);
    assert_eq!(allocator.snapshot().live_bytes, 0);
    assert_eq!(work.work_committed_bytes(), Some(0));
}

#[test]
fn original_task_refusal_preserves_the_published_prefix() {
    use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};

    let manager = LocalMemoryManager::for_worker(128 * 1024, 0, NARROW_CHARGE).unwrap();
    let query = manager.open_query(ExternalRef::new(29, 30), None).unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let allocator = Arc::new(AttributingAllocator::new(System));
    let lane = RetainedLane::new(1, TEST_CLEANUP_ROWS).unwrap();
    let control = RuntimeErrorState::default();
    let mut turn = DriverTurn::new(NonZeroU64::MIN);
    let mut conversions = Default::default();
    let mut step =
        DriverStep::new(&control, &mut turn, &mut conversions).with_memory_scope(Some(&scope));
    let narrow = scope
        .run(|| fixture_chunk(vec![column(buffer(&allocator, NARROW_BYTES))]))
        .unwrap();
    assert!(lane.append(&narrow, &[0], None, &mut step).unwrap());
    let snapshot = lane.snapshot(Some(0)).unwrap();
    let generation = lane.events().generation();
    let wide = scope
        .run(|| fixture_chunk(vec![column(buffer(&allocator, WIDE_BYTES))]))
        .unwrap();
    let failure = lane.append(&wide, &[0], None, &mut step).unwrap_err();
    let facts = failure.failure_fact().resource().unwrap();
    assert_eq!(facts.limit, Some(NARROW_CHARGE));
    assert_eq!(facts.committed, Some(NARROW_CHARGE));
    assert_eq!(facts.requested, Some(WIDE_CHARGE));
    assert_eq!(lane.snapshot(Some(0)).unwrap(), snapshot);
    assert_eq!(lane.events().generation(), generation);

    let (position, retained) = borrow(&lane, 0);
    lane.acknowledge(0, position).unwrap();
    lane.withdraw(0).unwrap();
    lane.cleanup_turn();
    drop(wide);
    drop(narrow);
    assert_eq!(query.accounted_bytes(), NARROW_CHARGE as i64);
    drop(retained);
    assert_eq!(query.accounted_bytes(), 0);
}

#[test]
fn compact_projection_releases_excluded_backing_but_preserves_real_shared_backing() {
    for shares_backing in [false, true] {
        let (_authority, work) = work(32 * 1024);
        let lane = RetainedLane::new(1, TEST_CLEANUP_ROWS).unwrap();
        let allocator = Arc::new(AttributingAllocator::new(System));
        let source = prepared_chunk(&work, || {
            let narrow = buffer(&allocator, NARROW_BYTES);
            let wide = if shares_backing {
                narrow.clone()
            } else {
                buffer(&allocator, WIDE_BYTES)
            };
            vec![column(narrow), column(wide)]
        });
        check_work(Some(&work)).unwrap();
        let total = if shares_backing {
            NARROW_CHARGE
        } else {
            NARROW_CHARGE + WIDE_CHARGE
        };
        assert_eq!(work.work_committed_bytes(), Some(total));
        let source_array = Arc::downgrade(&source.columns()[0]);
        let excluded_array = Arc::downgrade(&source.columns()[1]);
        assert!(append(&lane, &source, &[0], &work));

        drop(source);
        assert!(excluded_array.upgrade().is_none());
        assert_eq!(allocator.snapshot().live_bytes, NARROW_CHARGE);
        assert_eq!(work.work_committed_bytes(), Some(NARROW_CHARGE));
        let (position, projected) = borrow(&lane, 0);
        assert!(Arc::ptr_eq(
            &source_array.upgrade().unwrap(),
            &projected.columns()[0]
        ));
        assert_eq!(projected.columns().len(), 1);
        assert_eq!(projected.len(), ROWS);
        lane.acknowledge(0, position).unwrap();
        lane.withdraw(0).unwrap();
        assert_eq!(lane.cleanup_turn().progress, CleanupProgress::Idle);

        // The retained sequence is empty, but the reader transferred its
        // actual alias. Its final foreign-thread release settles the Work.
        assert_eq!(allocator.snapshot().live_bytes, NARROW_CHARGE);
        std::thread::spawn(move || drop(projected)).join().unwrap();
        assert!(source_array.upgrade().is_none());
        assert_eq!(allocator.snapshot().live_bytes, 0);
        assert_eq!(work.work_committed_bytes(), Some(0));
    }
}

#[test]
fn retained_dictionary_is_compacted_before_first_visibility_for_all_readers() {
    use arrow::{
        array::{DictionaryArray, Int32Array, StringArray},
        buffer::OffsetBuffer,
        datatypes::{Field, Int32Type},
    };

    let (_authority, work) = work(32 * 1024);
    let lane = RetainedLane::new(2, TEST_CLEANUP_ROWS).unwrap();
    let allocator = Arc::new(AttributingAllocator::new(System));
    let body = work
        .run_work_scope(|| buffer(&allocator, WIDE_BYTES))
        .unwrap();
    let values: ArrayRef = Arc::new(StringArray::new(
        OffsetBuffer::new(vec![0, 16, WIDE_BYTES as i32].into()),
        body,
        None,
    ));
    let original = Arc::downgrade(&values);
    use crate::exec::chunk::{ChunkSchema, ChunkSlotSchema};
    use arrow::array::Array;
    use novarocks_type_contract::ValueTypeStorageLifetime;
    let array = Arc::new(DictionaryArray::<Int32Type>::new(
        Int32Array::from(vec![Some(0), None, Some(0)]),
        values,
    )) as ArrayRef;
    let storage = ValueTypeStorageLifetime::pure();
    let slot = ChunkSlotSchema::try_new_typed(
        SlotId(0),
        Arc::new(Field::new("city", array.data_type().clone(), true)),
        FunctionValueType::new(DataType::Utf8, true)
            .typed_binding()
            .clone(),
        None,
        storage.clone(),
    )
    .unwrap();
    let chunk = Chunk::try_new_typed_with_columns_owned_observed::<ExecutionFailure, _>(
        Arc::new(ChunkSchema::try_new_typed(vec![slot], storage.clone()).unwrap()),
        vec![array],
        ROWS,
        storage,
        |_| Ok(()),
    )
    .unwrap();
    assert!(append(&lane, &chunk, &[0], &work));
    drop(chunk);
    assert_eq!(original.strong_count(), 0);
    assert_eq!(allocator.snapshot().live_bytes, 0);
    let (fast_position, fast) = borrow(&lane, 0);
    let compacted = Arc::downgrade(&fast.columns()[0]);
    let dictionary = fast.columns()[0]
        .as_any()
        .downcast_ref::<DictionaryArray<Int32Type>>()
        .unwrap();
    assert_eq!(dictionary.values().len(), 1);
    assert_eq!(
        dictionary.keys_iter().collect::<Vec<_>>(),
        [Some(0), None, Some(0)]
    );
    lane.acknowledge(0, fast_position).unwrap();
    drop(fast);
    let (slow_position, slow) = borrow(&lane, 1);
    assert!(Arc::ptr_eq(
        &compacted.upgrade().unwrap(),
        &slow.columns()[0]
    ));
    lane.acknowledge(1, slow_position).unwrap();
    lane.withdraw(0).unwrap();
    lane.withdraw(1).unwrap();
    assert_eq!(lane.cleanup_turn().progress, CleanupProgress::Idle);
    assert_eq!(compacted.strong_count(), 1);
    drop(slow);
    assert_eq!(compacted.strong_count(), 0);
}
